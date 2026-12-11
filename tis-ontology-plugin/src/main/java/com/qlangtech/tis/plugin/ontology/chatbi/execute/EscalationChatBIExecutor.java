/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a copy of the
 * License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology.chatbi.execute;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIConstants;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIResult;
import com.qlangtech.tis.plugin.ontology.chatbi.ExecutionContext;
import com.qlangtech.tis.plugin.ontology.chatbi.TraceStep;
import com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult;

/**
 * auto 模式升级编排（07a §3.6）：pipeline 先行 → 按 {@link ChatBIResult.FailureKind}
 * 矩阵判定 → 发 escalation step → 转 {@link ReactChatBIExecutor} 并注入初始 observation。
 *
 * <h3>升级条件矩阵（唯一权威表，07a §3.6.1）</h3>
 * <table border="1">
 *   <tr><th>pipeline 结局</th><th>升级？</th><th>理由</th></tr>
 *   <tr><td>校验通过</td><td>否（成功返回）</td><td>—</td></tr>
 *   <tr><td>keyword 白名单失败</td><td><b>否，直接 fail</b></td><td>安全边界，不重试不升级</td></tr>
 *   <tr><td>AST/EXPLAIN 校验失败且重试耗尽</td><td><b>是</b></td><td>盲重试无信息增量，需再检索</td></tr>
 *   <tr><td>SQL 提取失败</td><td><b>是</b></td><td>agent JSON 协议反而更稳</td></tr>
 *   <tr><td>LLM API 调用失败</td><td>否，直接 fail</td><td>基础设施错误，升级无意义</td></tr>
 *   <tr><td>检索结果为空</td><td>否，直接 fail</td><td>无 grounding，编排者已拦截</td></tr>
 * </table>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class EscalationChatBIExecutor {

    public static final EscalationChatBIExecutor INSTANCE = new EscalationChatBIExecutor();

    /**
     * 升级编排需要同时驱动 Pipeline（先行）与 React（升级后）两个执行器：
     * 宿主 DefaultChatBIService 同时实现 PipelineServices 与 ReactServices，
     * 本接口为两者的合取（无新方法，纯类型收窄）。
     */
    public interface CombinedChatBIServices extends PipelineChatBIExecutor.PipelineServices, ReactChatBIExecutor.ReactServices {
    }

    private EscalationChatBIExecutor() {
    }

    public ChatBIResult execute(ExecutionContext ctx, CombinedChatBIServices services) {
        // 1) pipeline 先行（AutoModeConfig 的 modeToken=auto，pipeline 侧 trace 数据带 auto 标记）
        ChatBIResult pipelineResult = PipelineChatBIExecutor.INSTANCE.execute(ctx, services);

        // 2) 成功 → 直接返回（简单题零额外开销）
        if (pipelineResult.isSuccess()) {
            return withMode(pipelineResult);
        }

        // 2.5) 优雅取消检查点：pipeline 侧已终止（cancelled step 已发出）→ 直接透传，
        // 不重复发 step、不升级；取消落在 pipeline 返回之后、升级判定之前的间隙由
        // isCancelled 补位（shouldEscalate 白名单本就不含 CANCELLED）
        if (pipelineResult.getFailureKind() == ChatBIResult.FailureKind.CANCELLED) {
            return withMode(pipelineResult);
        }
        if (ctx.isCancelled()) {
            ctx.emitCancelledStep();
            return ctx.cancelledResult(pipelineResult.turns());
        }

        // 3) 升级矩阵判定：枚举白名单（不解析错误字符串，07a §3.6.1）
        ChatBIResult.FailureKind kind = pipelineResult.getFailureKind();
        if (!shouldEscalate(kind)) {
            return withMode(pipelineResult);
        }

        // 4) 升级：发独立 TraceStep 供前端渲染提示条（07a §3.6.2）
        JSONObject escalationData = new JSONObject();
        escalationData.put(ChatBIConstants.KEY_MODE, ctx.modeConfig().modeToken());
        escalationData.put(ChatBIConstants.KEY_TURN, 0);
        escalationData.put(ChatBIConstants.KEY_FAIL_REASON, pipelineResult.error());
        escalationData.put(ChatBIConstants.KEY_FAILED_SQL, lastFailedSql(pipelineResult));
        ctx.emitStep(new TraceStep(ChatBIConstants.STEP_ESCALATION, true,
                "pipeline failed after " + pipelineResult.turns() + " attempts, escalating to agent mode",
                escalationData, 0));

        // 5) 升级上下文传递：失败 SQL + 校验错误作为 agent 初始 observation（信息增量，非重头再来）
        String bootstrap = AgentPrompts.buildEscalationUserPrompt(ctx.nlq(),
                ctx.retrievalResult().promptContext(),
                lastFailedSql(pipelineResult), pipelineResult.error(), kind);

        // 6) 转 React 执行器：escalated 翻转 + agent 预算继承 React（Auto extends ReactModeConfig）
        return ReactChatBIExecutor.INSTANCE.execute(ctx.withEscalated(), services, bootstrap);
    }

    /**
     * 升级白名单：仅 {VALIDATION_EXHAUSTED, EXTRACT_EXHAUSTED}（07a §3.6.1）。
     */
    public static boolean shouldEscalate(ChatBIResult.FailureKind kind) {
        return kind == ChatBIResult.FailureKind.VALIDATION_EXHAUSTED
                || kind == ChatBIResult.FailureKind.EXTRACT_EXHAUSTED;
    }

    /** pipeline 结果统一带 auto 模式标记（escalated 态已在 result 内携带） */
    private ChatBIResult withMode(ChatBIResult pipelineResult) {
        if (pipelineResult.isSuccess()) {
            return ChatBIResult.success(pipelineResult.sql(), pipelineResult.data(), pipelineResult.trace(),
                    pipelineResult.reqId(), ChatBIResult.MODE_AUTO,
                    pipelineResult.escalated(), pipelineResult.turns());
        }
        return ChatBIResult.fail(pipelineResult.error(), pipelineResult.trace(), pipelineResult.reqId(),
                pipelineResult.exception(), ChatBIResult.MODE_AUTO,
                pipelineResult.escalated(), pipelineResult.turns(), pipelineResult.getFailureKind());
    }

    /**
     * 从 pipeline trace 的 extract step 中取最后一次尝试的 SQL（升级上下文用；
     * EXTRACT_EXHAUSTED 时 extract step 缺席 → 返回 null，走独立措辞）。
     */
    private String lastFailedSql(ChatBIResult pipelineResult) {
        String failedSql = null;
        for (TraceStep step : pipelineResult.trace()) {
            if (com.qlangtech.tis.plugin.ontology.chatbi.ChatBIConstants.STEP_EXTRACT.equals(step.step())
                    && step.data() != null) {
                failedSql = step.data().getString("sql");
            }
        }
        return failedSql;
    }
}
