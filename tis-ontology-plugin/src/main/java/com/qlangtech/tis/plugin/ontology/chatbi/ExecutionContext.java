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
package com.qlangtech.tis.plugin.ontology.chatbi;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.RetrievalConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;

import java.util.List;
import java.util.function.Consumer;

/**
 * 请求级上下文（07a §3.3）：编排者检索一次后组装，模式子类的 {@code execute(ctx)}
 * 与执行器共用。无状态执行器单例 + 请求级上下文，天然并发安全。
 *
 * <p>
 * 与设计文档的偏差说明：设计原稿将本 record 放 core（tis-plugin），但
 * {@link RetryConfig} 等四个配置类在实现层（{@code chatbi/config/}），core
 * 引用它们会违反依赖方向（core 不得依赖实现层），故本 record 落实现层——
 * core 侧仅保留 {@link ExecutionModeConfig} 抽象基类的抽象执行入口签名所需的
 * {@code ChatBIResult}（已扩展）与 {@link ChatBIConstants}（已扩展 step/data 键）。
 * {@code ExecutionModeConfig} 基类同样落实现层（宿主 EnableChatBI 在实现层，
 * 其嵌套子表单机制要求基类与宿主同层）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public record ExecutionContext(
        String domain,
        String nlq,
        boolean forceQueryExecute,
        /** Step1 检索结果，编排者统一执行后传入（升级路径不重复检索） */
        RetrievalResult retrievalResult,
        LLMProvider llmProvider,
        RetryConfig retryConfig,
        ValidationConfig validationConfig,
        ExecutionConfig executionConfig,
        RetrievalConfig retrievalConfig,
        /** 被分派的模式子类实例；React/Auto 执行器入口收敛转型取预算参数 */
        ExecutionModeConfig modeConfig,
        /** SSE 透出（stepCallback），可为 null（离线测试/无订阅场景） */
        Consumer<TraceStep> stepCallback,
        /** trace 收集（jsonl 落盘原料，与 stepCallback 同步 append） */
        List<TraceStep> traceSink,
        String reqId,
        /** 升级态（auto 模式 pipeline 失败后升级到 agent 时为 true，07a §3.9） */
        boolean escalated,
        /** 取消标志 + token 累计（可为 null：离线测试/无订阅场景），优雅取消语义见 CancellationHandle */
        CancellationHandle cancellation) {

    /**
     * 兼容构造器：既有测试/调用点（14 参）零改动，cancellation 缺省 null。
     */
    public ExecutionContext(String domain, String nlq, boolean forceQueryExecute,
                            RetrievalResult retrievalResult, LLMProvider llmProvider,
                            RetryConfig retryConfig, ValidationConfig validationConfig,
                            ExecutionConfig executionConfig, RetrievalConfig retrievalConfig,
                            ExecutionModeConfig modeConfig, Consumer<TraceStep> stepCallback,
                            List<TraceStep> traceSink, String reqId, boolean escalated) {
        this(domain, nlq, forceQueryExecute, retrievalResult, llmProvider,
                retryConfig, validationConfig, executionConfig, retrievalConfig, modeConfig,
                stepCallback, traceSink, reqId, escalated, null);
    }

    /**
     * 双通道 trace 收集：同时 append 到 traceSink（jsonl 落盘原料）与 stepCallback（SSE 透出）。
     */
    public void emitStep(TraceStep step) {
        traceSink.add(step);
        if (stepCallback != null) {
            stepCallback.accept(step);
        }
    }

    /**
     * 派生升级态上下文（EscalationChatBIExecutor 升级瞬间调用）：共享同一 traceSink /
     * stepCallback / cancellation，仅 escalated 翻转——升级后的 agent 步骤与结果均携带升级标记。
     */
    public ExecutionContext withEscalated() {
        return new ExecutionContext(domain, nlq, forceQueryExecute, retrievalResult, llmProvider,
                retryConfig, validationConfig, executionConfig, retrievalConfig, modeConfig,
                stepCallback, traceSink, reqId, true, cancellation);
    }

    /** 用户是否已发起终止（cancellation 为 null 视为未取消） */
    public boolean isCancelled() {
        return cancellation != null && cancellation.isCancelled();
    }

    /**
     * 累计一次 LLM 调用的 token 消耗（prompt + completion），并触发 SSE 推送。
     * cancellation 为 null 或响应失败时为 no-op（离线测试 / 无订阅场景静默跳过）。
     */
    public void accumulateTokens(LLMProvider.LLMResponse resp) {
        if (cancellation == null || resp == null || !resp.isSuccess()) {
            return;
        }
        cancellation.addTokens(resp.getPromptTokens() + resp.getCompletionTokens());
    }

    /** 发出「查询已被用户终止」trace step（trace 落盘 + SSE 透出双通道）。 */
    public void emitCancelledStep() {
        JSONObject data = new JSONObject();
        data.put(ChatBIConstants.KEY_MODE, modeConfig != null ? modeConfig.modeToken() : ChatBIResult.MODE_PIPELINE);
        emitStep(new TraceStep(ChatBIConstants.STEP_CANCELLED, true, "查询已被用户终止", data, 0));
    }

    /** 组装取消终态结果（不重试不升级）。 */
    public ChatBIResult cancelledResult(int turns) {
        return ChatBIResult.fail("查询已被用户终止", traceSink, reqId, null,
                modeConfig != null ? modeConfig.modeToken() : ChatBIResult.MODE_PIPELINE,
                escalated, turns, ChatBIResult.FailureKind.CANCELLED);
    }
}
