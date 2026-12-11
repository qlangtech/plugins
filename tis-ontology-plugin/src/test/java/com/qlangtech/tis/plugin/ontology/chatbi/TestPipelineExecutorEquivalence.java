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

import com.alibaba.fastjson.JSON;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.PipelineModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.PipelineChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult;
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import org.junit.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * M1 验收（07a §3.4 / §8.1 TestPipelineExecutorEquivalence）：
 * mode=pipeline 下新 {@link PipelineChatBIExecutor} 的 trace 与改造前
 * {@code DefaultChatBIService.ask()} 的行为逐行一致。
 *
 * <p>
 * 等价性策略：不依赖真 LLM/网络——用<b>脚本化 LLM</b>（直接覆写
 * {@code PipelineServices.invokeLLM}，HTTP 层桩不需要）+ <b>固定 RetrievalResult</b>
 * 驱动两条路径：
 * <ol>
 *   <li><b>基线（参考实现）</b>：测试内镜像重构前 ask() 的 Step2~6 原始逻辑
 *       （从 git 历史 {@code DefaultChatBIService} 平移而来，含
 *       {@code reason().contains("keyword")} 判定原语义），产出黄金 trace；</li>
 *   <li><b>新路径</b>：{@code PipelineModeConfig.execute(ctx)} 走
 *       {@link PipelineChatBIExecutor}；</li>
 * </ol>
 * 两条路径同一脚本序列下 trace 逐步骤比对（step/ok/message/data/millis 逐字段相等），
 * 结果 ChatBIResult 的 sql/error/failureKind 语义一致。覆盖场景：
 * 首轮命中、校验失败→重试后命中、keyword 违规（不重试）、LLM API 失败、提取失败。
 *
 * <p>
 * millis 为运行期实测值，比对前统一归零（结构等价，非耗时等价）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class TestPipelineExecutorEquivalence {

    // ===================================================================
    //  fixtures
    // ===================================================================

    private static RetrievalResult fixedRetrieval() {
        LinkerInfo linker = new LinkerInfo("toy_sales_toy_stores", "MANY_TO_ONE", "N:1",
                "toy_sales", "Store_ID", "toy_stores", "Store_ID");
        return new RetrievalResult(
                "graphrag-context-for-equivalence-test",
                List.of("toy_sales", "toy_stores"),
                List.of(linker),
                List.of("销售额"));
    }

    private static RetryConfig retryConfig(int maxRetry) {
        RetryConfig config = new RetryConfig();
        config.maxRetry = maxRetry;
        config.explainTimeout = Duration.ofSeconds(5);
        return config;
    }

    private static ValidationConfig validationConfig() {
        ValidationConfig config = new ValidationConfig();
        config.enableExplain = false; // EXPLAIN 走 JDBC，离线测试关闭（keyword/AST 纯内存）
        config.enableKeywordCheck = true;
        config.enableAstCheck = true;
        config.allowedFirstKeywords = ValidationConfig.dftAllowedFirstKeywords();
        config.forbiddenKeywords = ValidationConfig.dftForbiddenKeywords();
        config.safeFunctions = ValidationConfig.dftSafeFunctions();
        return config;
    }

    private static ExecutionConfig executionConfig() {
        ExecutionConfig config = new ExecutionConfig();
        config.executeQuery = false; // 执行走 JDBC，离线关闭（SQL 生成与校验链路已覆盖）
        config.maxResultRows = 200;
        config.queryTimeout = Duration.ofSeconds(30);
        return config;
    }

    /** 脚本化 LLM 响应序列（按调用次序弹出） */
    private static LLMResponseQueue queue(String... contents) {
        return new LLMResponseQueue(List.of(contents));
    }

    private static class LLMResponseQueue {
        final List<String> contents;
        int idx = 0;

        LLMResponseQueue(List<String> contents) {
            this.contents = contents;
        }

        LLMProvider.LLMResponse next() {
            String content = contents.get(Math.min(idx, contents.size() - 1));
            idx++;
            LLMProvider.LLMResponse resp = new LLMProvider.LLMResponse(nullExecuteLog());
            resp.setSuccess(true);
            resp.setModel("stub-model");
            resp.setPromptTokens(100);
            resp.setCompletionTokens(50);
            resp.setContent(content);
            return resp;
        }
    }

    /** ExecuteLog 兜底桩（LLMResponse 构造必填；离线测试不落日志） */
    private static com.qlangtech.tis.plugin.llm.log.ExecuteLog nullExecuteLog() {
        UserPrompt prompt = new UserPrompt("equivalence", "prompt");
        com.qlangtech.tis.aiagent.core.IAgentContext ctx = com.qlangtech.tis.aiagent.core.IAgentContext.createNull();
        return com.qlangtech.tis.plugin.llm.log.ExecuteLog.create(false, prompt, ctx, null);
    }

    /** 共享脚本化 LLM/校验/执行的 services 桩 */
    private static class StubServices implements PipelineChatBIExecutor.PipelineServices {
        final LLMResponseQueue llmQueue;
        // 校验结果脚本化：按调用次序弹出（null = 走真实 KeywordWhitelist+AST 校验链）
        final List<ValidationResult> scriptedValidations;
        int valIdx = 0;

        StubServices(LLMResponseQueue llmQueue, List<ValidationResult> scriptedValidations) {
            this.llmQueue = llmQueue;
            this.scriptedValidations = scriptedValidations;
        }

        @Override
        public LLMProvider.LLMResponse invokeLLM(String domain, UserPrompt userPrompt, List<String> systemPrompt) {
            return llmQueue.next();
        }

        @Override
        public ValidationResult validateSql(String domain, String sql, RetrievalResult context, boolean enableExplain) {
            if (scriptedValidations.isEmpty()) {
                // 走真实校验链（KeywordWhitelist + AST，纯内存）
                return realValidate(sql, context);
            }
            return scriptedValidations.get(Math.min(valIdx++, scriptedValidations.size() - 1));
        }

        /** 真实校验链镜像（与 DefaultChatBIService.validateSql 同构，去 EXPLAIN） */
        private ValidationResult realValidate(String sql, RetrievalResult context) {
            com.qlangtech.tis.plugin.ontology.chatbi.validation.KeywordWhitelistValidator kwValidator
                    = new com.qlangtech.tis.plugin.ontology.chatbi.validation.KeywordWhitelistValidator();
            ValidationResult kwResult = kwValidator.validate(sql, context);
            if (!kwResult.valid()) {
                return kwResult;
            }
            com.qlangtech.tis.plugin.ontology.chatbi.validation.AstValidator astValidator
                    = new com.qlangtech.tis.plugin.ontology.chatbi.validation.AstValidator();
            return astValidator.validate(sql, context);
        }

        @Override
        public QueryResult executeQuery(String domain, RetrievalResult retrievalContext, String sql) {
            throw new IllegalStateException("executeQuery shall not be invoked in offline equivalence test");
        }
    }

    // ===================================================================
    //  基线参考实现（重构前 ask() Step2~6 的原始逻辑，git 历史平移）
    // ===================================================================

    /**
     * 重构前的原逻辑（行为基准）：prompt → while 重试 → 执行。
     * keyword 特判保留原 {@code reason().contains("keyword")} 语义。
     * fail/成功出口返回 [errorText 或 null, candidateSql, attempt]，trace 就地累积。
     */
    private static Object[] baselinePipeline(String nlq, RetrievalResult retrievalResult,
                                             StubServices services, List<TraceStep> trace) {
        String domain = "equivalence-domain";
        int maxRetry = 2;
        boolean enableExplain = false;

        String graphragContext = retrievalResult.promptContext();
        List<String> systemPrompt = com.qlangtech.tis.plugin.ontology.chatbi.prompt.PromptBuilder
                .buildSystemPrompt(graphragContext);
        UserPrompt userPrompt = com.qlangtech.tis.plugin.ontology.chatbi.prompt.PromptBuilder
                .buildInitialPrompt(nlq, graphragContext);
        int tokens = com.qlangtech.tis.plugin.ontology.chatbi.prompt.PromptBuilder
                .estimateTokens(systemPrompt.get(0) + userPrompt.getPrompt());
        trace.add(TraceStep.prompt(tokens, systemPrompt.get(0), userPrompt.getPrompt()));

        String candidateSql = null;
        ValidationResult validationResult = null;
        int attempt = 0;

        while (attempt <= maxRetry) {
            attempt++;
            LLMProvider.LLMResponse llmResponse = services.invokeLLM(domain, userPrompt, systemPrompt);

            if (!llmResponse.isSuccess()) {
                String error = "LLM invocation failed: " + llmResponse.getErrorMessage();
                trace.add(TraceStep.error("llm", error, null));
                return new Object[]{error, null, attempt - 1};
            }
            trace.add(TraceStep.llm(llmResponse.getModel(), llmResponse.getPromptTokens(),
                    llmResponse.getCompletionTokens(), llmResponse.getContent(), 0));

            candidateSql = com.qlangtech.tis.plugin.ontology.chatbi.prompt.PromptBuilder
                    .extractSqlFromCodeBlock(llmResponse.getContent());
            if (candidateSql.isBlank()) {
                String error = "Failed to extract SQL from LLM response";
                trace.add(TraceStep.error("extract", error, null));
                return new Object[]{error, null, attempt};
            }
            trace.add(TraceStep.extract(candidateSql));

            validationResult = services.validateSql(domain, candidateSql, retrievalResult, enableExplain);
            com.alibaba.fastjson.JSONObject issues = new com.alibaba.fastjson.JSONObject();
            issues.put("issues", validationResult.issues());
            Exception exp = null;
            if ((exp = validationResult.exception()) != null) {
                Throwable cause = exp.getCause();
                issues.put("exception", org.apache.commons.lang3.exception.ExceptionUtils
                        .getStackTrace(cause != null ? cause : exp));
            }
            trace.add(TraceStep.validate(validationResult.valid(), validationResult.reason(), issues));

            if (validationResult.valid()) {
                break;
            }

            // 原始 keyword 特判语义（字符串匹配）
            if (validationResult.reason() != null && validationResult.reason().contains("keyword")) {
                return new Object[]{validationResult.reasonAndIssue(), null, attempt - 1};
            }

            if (attempt <= maxRetry) {
                userPrompt = com.qlangtech.tis.plugin.ontology.chatbi.prompt.PromptBuilder
                        .buildRetryPrompt(nlq, retrievalResult.promptContext(),
                                candidateSql, validationResult.reasonAndIssue());
            } else {
                return new Object[]{validationResult.reasonAndIssue(), null, attempt};
            }
        }

        // executeQuery=false（离线），校验通过即成功
        if (validationResult.valid()) {
            return new Object[]{null, candidateSql, attempt - 1};
        }
        return new Object[]{validationResult.reasonAndIssue(), null, attempt};
    }

    // ===================================================================
    //  等价性断言
    // ===================================================================

    private record PathOutcome(String error, String sql, ChatBIResult.FailureKind failureKind, String traceJson) {
    }

    private PathOutcome runBaseline(String nlq, RetrievalResult retrieval, StubServices services) {
        List<TraceStep> trace = new ArrayList<>();
        Object[] outcome = baselinePipeline(nlq, retrieval, services, trace);
        String error = (String) outcome[0];
        return new PathOutcome(error, (String) outcome[1], null, renderTrace(trace));
    }

    private PathOutcome runNewPath(String nlq, RetrievalResult retrieval, StubServices services) {
        List<TraceStep> trace = new ArrayList<>();
        PipelineModeConfig modeConfig = new PipelineModeConfig();
        modeConfig.setChatBIService(services);
        ExecutionContext ctx = new ExecutionContext("equivalence-domain", nlq, false,
                retrieval, null, retryConfig(2), validationConfig(), executionConfig(),
                null, modeConfig, null, trace, "reqId-fixed", false);
        ChatBIResult result = modeConfig.execute(ctx);
        return new PathOutcome(result.error(), result.sql(), result.getFailureKind(), renderTrace(trace));
    }

    /** trace 归一化渲染：millis 归零、JSON 逐字段排序序列化 */
    private String renderTrace(List<TraceStep> trace) {
        StringBuilder sb = new StringBuilder();
        for (TraceStep step : trace) {
            // millis 是运行期实测，比对结构时归零
            com.alibaba.fastjson.JSONObject normalized = JSON.parseObject(
                    JSON.toJSONString(new TraceStep(step.step(), step.ok(), step.message(), step.data(), 0L)));
            sb.append(normalized.toJSONString()).append('\n');
        }
        return sb.toString();
    }

    private void assertEquivalence(String scenario, java.util.function.Supplier<StubServices> servicesFactory) {
        // 两条路径各用独立桩实例：queue/校验脚本按调用次序消费，共享实例会被基线先耗尽
        RetrievalResult retrieval = fixedRetrieval();
        PathOutcome baseline = runBaseline(scenario, retrieval, servicesFactory.get());
        PathOutcome newPath = runNewPath(scenario, retrieval, servicesFactory.get());

        assertEquals("[" + scenario + "] trace 逐行等价", baseline.traceJson(), newPath.traceJson());
        assertEquals("[" + scenario + "] error 语义等价",
                baseline.error() == null ? null : normalizeError(baseline.error()),
                newPath.error() == null ? null : normalizeError(newPath.error()));
        assertEquals("[" + scenario + "] sql 等价", baseline.sql(), newPath.sql());
    }

    /** keyword 场景下基线（reasonAndIssue）与新路径（同字段）天然一致，无需归一 */
    private String normalizeError(String error) {
        return error;
    }

    @Test
    public void testFirstAttemptHit() {
        // 首轮命中：```sql 代码块 + 合法 SQL（AST 校验通过）
        assertEquivalence("first-attempt-hit", () -> new StubServices(
                queue("```sql\nSELECT Store_ID FROM toy_sales\n```"), List.of()));
    }

    @Test
    public void testRetryThenHit() {
        // 第 1 轮 AST 校验失败（非 keyword）→ 重试后命中。
        // 脚本化失败用无 exception 构造：ValidationResult.fail(reason, issues) 会兜底
        // new Exception(reason)，其 stackTrace 携带构造点行号，两路径行号不同必然不等价
        assertEquivalence("retry-then-hit", () -> {
            ValidationResult failAst = new ValidationResult(
                    false, "column not in subgraph: unknown_col", null, List.of("unknown_col"));
            return new StubServices(
                    queue("```sql\nSELECT unknown_col FROM toy_sales\n```",
                            "```sql\nSELECT Store_ID FROM toy_sales\n```"),
                    // 第 1 次校验失败（reason 不含 keyword → 重试），第 2 次成功
                    List.of(failAst, ValidationResult.ok()));
        });
    }

    @Test
    public void testKeywordViolationNoRetry() {
        // keyword 违规：不重试直接 fail（真实 keyword 校验链：DELETE 触发 forbidden）
        java.util.function.Supplier<StubServices> factory = () -> new StubServices(
                queue("```sql\nDELETE FROM toy_sales\n```"), List.of());
        PathOutcome baseline = runBaseline("keyword-scenario", fixedRetrieval(), factory.get());
        PathOutcome newPath = runNewPath("keyword-scenario", fixedRetrieval(), factory.get());

        assertEquals("[keyword-violation] trace 逐行等价", baseline.traceJson(), newPath.traceJson());
        assertEquals("[keyword-violation] error 语义等价",
                baseline.error(), newPath.error());
        assertTrue("keyword 场景应失败", newPath.error() != null);
        assertEquals("keyword 失败分类", ChatBIResult.FailureKind.KEYWORD_VIOLATION, newPath.failureKind());
    }

    @Test
    public void testValidationExhaustedFailureKind() {
        // 每轮都校验失败（reason 不含 keyword）→ maxRetry 耗尽 → VALIDATION_EXHAUSTED
        ValidationResult failAst = ValidationResult.fail(
                "column not in subgraph: unknown_col", List.of("unknown_col"));
        StubServices services = new StubServices(
                queue("```sql\nSELECT unknown_col FROM toy_sales\n```"),
                List.of(failAst, failAst, failAst));
        PathOutcome newPath = runNewPath("exhausted-scenario", fixedRetrieval(), services);

        assertTrue("耗尽场景应失败", newPath.error() != null);
        assertEquals("耗尽失败分类", ChatBIResult.FailureKind.VALIDATION_EXHAUSTED, newPath.failureKind());
    }

    @Test
    public void testExtractBlankFailureKind() {
        // 提取空白 → 立即 fail（现状行为），EXTRACT_EXHAUSTED。
        // LLM 输出 "```sql" 无换行：extractSqlFromCodeBlock 找到标记但无内容起始 → 返回 ""
        java.util.function.Supplier<StubServices> factory = () -> new StubServices(
                queue("```sql"), List.of());
        PathOutcome baseline = runBaseline("extract-scenario", fixedRetrieval(), factory.get());
        PathOutcome newPath = runNewPath("extract-scenario", fixedRetrieval(), factory.get());

        assertEquals("[extract-blank] trace 逐行等价", baseline.traceJson(), newPath.traceJson());
        assertEquals("[extract-blank] error 语义等价", baseline.error(), newPath.error());
        assertEquals("提取失败分类", ChatBIResult.FailureKind.EXTRACT_EXHAUSTED, newPath.failureKind());
    }

    @Test
    public void testLlmApiFailureFailureKind() {
        // LLM API 失败 → 立即 fail，LLM_API
        java.util.function.Supplier<StubServices> factory = () -> new StubServices(queue("irrelevant"), List.of()) {
            @Override
            public LLMProvider.LLMResponse invokeLLM(String domain, UserPrompt userPrompt, List<String> systemPrompt) {
                LLMProvider.LLMResponse resp = new LLMProvider.LLMResponse(nullExecuteLog());
                resp.setSuccess(false);
                resp.setErrorMessage("connection refused");
                return resp;
            }
        };
        PathOutcome baseline = runBaseline("llm-api-scenario", fixedRetrieval(), factory.get());
        PathOutcome newPath = runNewPath("llm-api-scenario", fixedRetrieval(), factory.get());

        assertEquals("[llm-api] trace 逐行等价", baseline.traceJson(), newPath.traceJson());
        assertEquals("[llm-api] error 语义等价", baseline.error(), newPath.error());
        assertEquals("LLM API 失败分类", ChatBIResult.FailureKind.LLM_API, newPath.failureKind());
    }
}
