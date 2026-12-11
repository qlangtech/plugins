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
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIConstants;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIResult;
import com.qlangtech.tis.plugin.ontology.chatbi.ExecutionContext;
import com.qlangtech.tis.plugin.ontology.chatbi.QueryResult;
import com.qlangtech.tis.plugin.ontology.chatbi.TraceStep;
import com.qlangtech.tis.plugin.ontology.chatbi.prompt.PromptBuilder;
import com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;

import java.util.List;
import java.util.Objects;

/**
 * 固定五步流水线执行器（07a §3.4）：原 {@code DefaultChatBIService.ask()} 的
 * prompt 组装 → 重试循环 → 执行段逐行迁入，仅做机械替换（ctx 取值 / trace 双通道 /
 * fail 出口设置 FailureKind），行为逐字节不变——M1 验收标准是 trace 黄金文件等价。
 *
 * <p>
 * keyword 特判从 {@code reason().contains("keyword")} 字符串匹配替换为
 * {@code KeywordWhitelistValidator} 的结果判别（判定语义不变：失败即不重试不升级，
 * 安全边界），消除升级矩阵对 reason 自由文本的耦合。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class PipelineChatBIExecutor {

    public static final PipelineChatBIExecutor INSTANCE = new PipelineChatBIExecutor();

    private PipelineChatBIExecutor() {
    }

    public ChatBIResult execute(ExecutionContext ctx, PipelineServices services) {

        final String domain = ctx.domain();
        final String nlq = ctx.nlq();
        final var retrievalResult = ctx.retrievalResult();
        final boolean enableExplain = ctx.validationConfig() != null && ctx.validationConfig().isEnableExplain();
        final int maxRetry = ctx.retryConfig() != null ? ctx.retryConfig().getMaxRetry() : 2;

        // Step 2: 拼装 Prompt
        String graphragContext = retrievalResult.promptContext();
        List<String> systemPrompt = PromptBuilder.buildSystemPrompt(graphragContext);
        UserPrompt userPrompt = PromptBuilder.buildInitialPrompt(nlq, graphragContext);
        int tokens = PromptBuilder.estimateTokens(systemPrompt.get(0) + userPrompt.getPrompt());
        TraceStep promptStep = TraceStep.prompt(tokens, systemPrompt.get(0), userPrompt.getPrompt());
        ctx.emitStep(promptStep);

        // Step 3-5: LLM 调用 + 校验 + 重试循环
        String candidateSql = null;
        ValidationResult validationResult = null;
        int attempt = 0;

        while (attempt <= maxRetry) {
            attempt++;

            // 优雅取消检查点：重试轮次边界（进行中的 LLM 调用不被打断，下一边界停止）
            if (ctx.isCancelled()) {
                ctx.emitCancelledStep();
                return ctx.cancelledResult(attempt - 1);
            }

            // Step 3: LLM 调用
            long t3 = System.currentTimeMillis();
            LLMProvider.LLMResponse llmResponse = services.invokeLLM(domain, userPrompt, systemPrompt);
            long t4 = System.currentTimeMillis();

            if (!llmResponse.isSuccess()) {
                String error = "LLM invocation failed: " + llmResponse.getErrorMessage();
                TraceStep llmErrStep = TraceStep.error(ChatBIConstants.STEP_LLM, error, null);
                ctx.emitStep(llmErrStep);
                return ChatBIResult.fail(error, ctx.traceSink(), ctx.reqId(), null,
                        ChatBIResult.MODE_PIPELINE, false, attempt - 1, ChatBIResult.FailureKind.LLM_API);
            }

            // token 消耗累计（成功响应才累计，触发 SSE AI_AGNET_TOKEN 推送）
            ctx.accumulateTokens(llmResponse);

            TraceStep llmStep = TraceStep.llm(llmResponse.getModel(), llmResponse.getPromptTokens(),
                    llmResponse.getCompletionTokens(), llmResponse.getContent(), t4 - t3);
            ctx.emitStep(llmStep);

            // 提取 SQL
            candidateSql = PromptBuilder.extractSqlFromCodeBlock(llmResponse.getContent());
            if (candidateSql.isBlank()) {
                String error = "Failed to extract SQL from LLM response";
                TraceStep extractErrStep = TraceStep.error(ChatBIConstants.STEP_EXTRACT, error, null);
                ctx.emitStep(extractErrStep);
                // 现状行为：提取失败立即短路 fail（不重试）；FailureKind 标 EXTRACT_EXHAUSTED
                // 供 auto 升级矩阵消费（07a §3.6.1 将提取失败定义为可升级——现状无重试语义，
                // 「耗尽」退化为首次即耗尽，trace 与结果 error 文本与原实现逐字节一致）
                return ChatBIResult.fail(error, ctx.traceSink(), ctx.reqId(), null,
                        ChatBIResult.MODE_PIPELINE, false, attempt, ChatBIResult.FailureKind.EXTRACT_EXHAUSTED);
            }
            TraceStep extractStep = TraceStep.extract(candidateSql);
            ctx.emitStep(extractStep);

            // Step 4: 静态校验
            validationResult = services.validateSql(domain, candidateSql, retrievalResult, enableExplain);
            JSONObject issues = new JSONObject();
            issues.put("issues", validationResult.issues());
            Exception exp = null;
            if ((exp = validationResult.exception()) != null) {
                Throwable cause = exp.getCause();
                issues.put("exception", org.apache.commons.lang3.exception.ExceptionUtils.getStackTrace(cause != null ? cause : exp));
            }
            TraceStep validateStep = TraceStep.validate(validationResult.valid(), validationResult.reason(), issues);
            ctx.emitStep(validateStep);

            if (validationResult.valid()) {
                break; // 校验通过，退出循环
            }

            // 校验失败：keyword 白名单失败不重试（安全边界，按校验器设置的 FailureKind 判别，
            // 不解析 reason 文本——07a 修订点，语义与原 contains("keyword") 匹配等价）
            if (validationResult.getFailureKind() == ChatBIResult.FailureKind.KEYWORD_VIOLATION) {
                return ChatBIResult.fail(validationResult.reasonAndIssue(), ctx.traceSink(), ctx.reqId(),
                        validationResult.exception(), ChatBIResult.MODE_PIPELINE, false, attempt - 1,
                        ChatBIResult.FailureKind.KEYWORD_VIOLATION);
            }

            // 其它失败：重试
            if (attempt <= maxRetry) {
                userPrompt = PromptBuilder.buildRetryPrompt(nlq, retrievalResult.promptContext(),
                        candidateSql, validationResult.reasonAndIssue());
            } else {
                // 重试耗尽仍校验失败：VALIDATION_EXHAUSTED（auto 模式下可升级）
                return ChatBIResult.fail(validationResult.reasonAndIssue(), ctx.traceSink(), ctx.reqId(),
                        validationResult.exception(), ChatBIResult.MODE_PIPELINE, false, attempt,
                        ChatBIResult.FailureKind.VALIDATION_EXHAUSTED);
            }
        }

        // Step 6: 执行（可选）
        QueryResult queryResult = null;
        boolean executeQuery = ctx.executionConfig() == null || ctx.executionConfig().isExecuteQuery();
        if (Objects.requireNonNull(validationResult, "validationResult can not be null").valid() && executeQuery) {
            // 优雅取消检查点：取消后不再执行 SQL
            if (ctx.isCancelled()) {
                ctx.emitCancelledStep();
                return ctx.cancelledResult(attempt - 1);
            }
            long t5 = System.currentTimeMillis();
            queryResult = services.executeQuery(domain, retrievalResult, candidateSql);
            long t6 = System.currentTimeMillis();
            TraceStep execStep = TraceStep.execute(queryResult.rowCount(), t6 - t5);
            ctx.emitStep(execStep);
        }

        if (validationResult.valid()) {
            return ChatBIResult.success(candidateSql, queryResult, ctx.traceSink(), ctx.reqId(),
                    ctx.modeConfig().modeToken(), ctx.escalated(), attempt - 1);
        }
        // 理论不可达（校验失败路径已全部在循环内返回）；兜底保持与原逻辑同形
        return ChatBIResult.fail(Objects.requireNonNull(validationResult).reasonAndIssue(), ctx.traceSink(),
                ctx.reqId(), validationResult.exception(), ChatBIResult.MODE_PIPELINE, false, attempt,
                ChatBIResult.FailureKind.VALIDATION_EXHAUSTED);
    }

    /**
     * 流水线对外部能力的依赖面（LLM 调用 / 校验 / 执行）：M1 从 DefaultChatBIService
     * 平移时以接口形态抽出，宿主服务实现之——行为不变，测试可脚本化替换。
     */
    public interface PipelineServices {

        LLMProvider.LLMResponse invokeLLM(String domain, UserPrompt userPrompt, List<String> systemPrompt);

        ValidationResult validateSql(String domain, String sql, RetrievalResult retrievalContext, boolean enableExplain);

        QueryResult executeQuery(String domain, RetrievalResult retrievalContext, String sql);
    }
}
