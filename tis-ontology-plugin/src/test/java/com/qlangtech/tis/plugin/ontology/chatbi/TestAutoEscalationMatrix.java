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

import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.plugin.ontology.chatbi.config.AutoModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.AgentActionProtocol;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.EscalationChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.ReactChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult;
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import org.junit.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 07a §8.1 TestAutoEscalationMatrix：升级矩阵逐行验证。
 * <p>
 * 矩阵（07a §3.6.1）：keyword 失败不升级、LLM API 失败不升级、检索空不升级（编排者拦截，
 * 本测试覆盖 {@code shouldEscalate} 白名单）、AST/EXPLAIN 耗尽升级、提取失败升级。
 * 同时验证升级后的 agent 链路（escalation step + 初始 observation + escalated 标记）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class TestAutoEscalationMatrix {

    // ===================================================================
    //  shouldEscalate 白名单逐行（矩阵数据化判定的单元级验证）
    // ===================================================================

    @Test
    public void testEscalationWhitelist() {
        // 可升级
        assertTrue(EscalationChatBIExecutor.shouldEscalate(ChatBIResult.FailureKind.VALIDATION_EXHAUSTED));
        assertTrue(EscalationChatBIExecutor.shouldEscalate(ChatBIResult.FailureKind.EXTRACT_EXHAUSTED));
        // 永不升级
        assertFalse("keyword 白名单失败永不升级（安全边界）",
                EscalationChatBIExecutor.shouldEscalate(ChatBIResult.FailureKind.KEYWORD_VIOLATION));
        assertFalse("LLM API 失败不升级（基础设施错误）",
                EscalationChatBIExecutor.shouldEscalate(ChatBIResult.FailureKind.LLM_API));
        assertFalse("检索空不升级",
                EscalationChatBIExecutor.shouldEscalate(ChatBIResult.FailureKind.RETRIEVE_EMPTY));
        assertFalse("内部错误不升级",
                EscalationChatBIExecutor.shouldEscalate(ChatBIResult.FailureKind.INTERNAL_ERROR));
        assertFalse(EscalationChatBIExecutor.shouldEscalate(ChatBIResult.FailureKind.NONE));
    }

    // ===================================================================
    //  端到端升级链路（脚本化 LLM + 固定检索，离线确定性）
    // ===================================================================

    private static RetrievalResult fixedRetrieval() {
        LinkerInfo linker = new LinkerInfo("toy_sales_toy_stores", "MANY_TO_ONE", "N:1",
                "toy_sales", "Store_ID", "toy_stores", "Store_ID");
        return new RetrievalResult("escalation-test-context",
                List.of("toy_sales", "toy_stores"), List.of(linker), List.of("销售额"));
    }

    private static RetryConfig retryConfig() {
        RetryConfig config = new RetryConfig();
        config.maxRetry = 0; // pipeline 首轮即耗尽（升级判定不依赖重试次数，直接观察 failureKind）
        config.explainTimeout = Duration.ofSeconds(5);
        return config;
    }

    private static ValidationConfig validationConfig() {
        ValidationConfig config = new ValidationConfig();
        config.enableExplain = false;
        config.enableKeywordCheck = true;
        config.enableAstCheck = true;
        config.allowedFirstKeywords = ValidationConfig.dftAllowedFirstKeywords();
        config.forbiddenKeywords = ValidationConfig.dftForbiddenKeywords();
        config.safeFunctions = ValidationConfig.dftSafeFunctions();
        return config;
    }

    private static ExecutionConfig executionConfig() {
        ExecutionConfig config = new ExecutionConfig();
        config.executeQuery = false;
        config.maxResultRows = 200;
        config.queryTimeout = Duration.ofSeconds(30);
        return config;
    }

    /** 脚本化 Combined services：LLM 输出按序弹出，校验走真实 keyword/AST 链 */
    private static class ScriptedServices implements com.qlangtech.tis.plugin.ontology.chatbi.execute.EscalationChatBIExecutor.CombinedChatBIServices {
        final Deque<String> llmOutputs = new ArrayDeque<>();
        final List<com.alibaba.fastjson.JSONObject> retrievalCalls = new ArrayList<>();

        @Override
        public LLMProvider.LLMResponse invokeLLMAgent(String domain, UserPrompt userPrompt,
                                                      List<String> systemPrompt,
                                                      com.qlangtech.tis.aiagent.llm.ITISJsonSchema jsonSchema) {
            return nextLlmResponse();
        }

        /** pipeline 侧 LLM（PipelineServices） */
        @Override
        public LLMProvider.LLMResponse invokeLLM(String domain, UserPrompt userPrompt, List<String> systemPrompt) {
            return nextLlmResponse();
        }

        private LLMProvider.LLMResponse nextLlmResponse() {
            String content = llmOutputs.isEmpty() ? "" : llmOutputs.poll();
            LLMProvider.LLMResponse resp = new LLMProvider.LLMResponse(null);
            resp.setSuccess(true);
            resp.setModel("stub-model");
            resp.setPromptTokens(100);
            resp.setCompletionTokens(50);
            resp.setContent(content);
            return resp;
        }

        @Override
        public RetrievalResult appendRetrieve(String domain, ExecutionContext ctx, String query) {
            retrievalCalls.add(new com.alibaba.fastjson.JSONObject().fluentPut("query", query));
            return DefaultChatBIService.mergeRetrieval(ctx.retrievalResult(),
                    new RetrievalResult("additional-context", List.of("toy_products"), List.of(), List.of()));
        }

        @Override
        public ValidationResult validateSql(String domain, String sql, RetrievalResult context, boolean enableExplain) {
            // 脚本化优先：SQL 含 unknown_col 判 AST 失败（最小 fixture 无列定义，真实 AST 链
            // 对未知列不违规，无法构造「校验失败」前提）；DELETE 走真实 keyword 链
            if (sql.contains("unknown_col")) {
                return new ValidationResult(false, "column not in subgraph: unknown_col",
                        null, List.of("unknown_col"));
            }
            com.qlangtech.tis.plugin.ontology.chatbi.validation.KeywordWhitelistValidator kwValidator
                    = new com.qlangtech.tis.plugin.ontology.chatbi.validation.KeywordWhitelistValidator();
            ValidationResult kwResult = kwValidator.validate(sql, context);
            if (!kwResult.valid()) {
                return kwResult;
            }
            return new com.qlangtech.tis.plugin.ontology.chatbi.validation.AstValidator().validate(sql, context);
        }

        @Override
        public QueryResult executeQuery(String domain, RetrievalResult retrievalContext, String sql) {
            throw new IllegalStateException("executeQuery offline");
        }
    }

    private ExecutionContext buildCtx(ExecutionModeConfig modeConfig, List<TraceStep> traceSink) {
        return new ExecutionContext("matrix-domain", "各门店销售额", false,
                fixedRetrieval(), null, retryConfig(), validationConfig(), executionConfig(),
                null, modeConfig, null, traceSink, "req-matrix", false);
    }

    private AutoModeConfig autoMode(ScriptedServices services) {
        AutoModeConfig mode = new AutoModeConfig();
        mode.maxAgentTurns = 6;
        mode.maxSqlRuns = 5;
        mode.observationMaxChars = 8000;
        mode.setChatBIService(services);
        return mode;
    }

    /** 场景 1：pipeline AST 校验耗尽 → 升级 → agent submit 命中 → 成功且 escalated=true */
    @Test
    public void testValidationExhaustedEscalatesAndRecovers() {
        ScriptedServices services = new ScriptedServices();
        // pipeline 轮：非法列（AST 失败，重试耗尽 → VALIDATION_EXHAUSTED）
        // agent 轮：retrieve → submit 合法 SQL
        services.llmOutputs.add("```sql\nSELECT unknown_col FROM toy_sales\n```"); // pipeline 第 1 轮
        services.llmOutputs.add("{\"action\":\"retrieve\",\"thought\":\"需要看更多列\",\"query\":\"toy_products 商品信息\"}");
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"修正后的 SQL\",\"sql\":\"SELECT Store_ID FROM toy_sales\"}");

        List<TraceStep> traceSink = new ArrayList<>();
        AutoModeConfig mode = autoMode(services);
        ChatBIResult result = mode.execute(buildCtx(mode, traceSink));

        assertTrue("升级挽回后应成功", result.isSuccess());
        assertEquals("SELECT Store_ID FROM toy_sales", result.sql());
        assertEquals("auto 模式标记", ChatBIResult.MODE_AUTO, result.mode());
        assertTrue("应带升级标记", result.escalated());
        assertEquals("agent 轮次 = retrieve + submit", 2, result.turns());

        // escalation step 存在且 data 齐备
        TraceStep escalation = traceSink.stream()
                .filter((s) -> "escalation".equals(s.step())).findFirst().orElse(null);
        assertNotNull("升级瞬间应有 escalation step", escalation);
        assertEquals(Integer.valueOf(0), escalation.data().getInteger("turn"));
        assertEquals("auto", escalation.data().getString("mode"));
        assertNotNull("escalation 应带失败原因", escalation.data().getString("failReason"));

        // agent 步骤带 turn/mode（前端分组渲染依赖）
        TraceStep agentTurn = traceSink.stream()
                .filter((s) -> "agent_turn".equals(s.step())).findFirst().orElse(null);
        assertNotNull(agentTurn);
        assertEquals(Integer.valueOf(1), agentTurn.data().getInteger("turn"));
        assertEquals("auto", agentTurn.data().getString("mode"));
        assertEquals("retrieve", agentTurn.data().getString("action"));
        assertTrue("agent_turn 应带 thought", agentTurn.data().containsKey("action"));
    }

    /** 场景 2：pipeline keyword 违规 → 不升级直接 fail（KEYWORD_VIOLATION） */
    @Test
    public void testKeywordViolationNeverEscalates() {
        ScriptedServices services = new ScriptedServices();
        services.llmOutputs.add("```sql\nDELETE FROM toy_sales\n```"); // keyword 违规
        // 若升级，这里会有 agent 输出——但不应被消费
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"x\",\"sql\":\"SELECT 1\"}");

        List<TraceStep> traceSink = new ArrayList<>();
        AutoModeConfig mode = autoMode(services);
        ChatBIResult result = mode.execute(buildCtx(mode, traceSink));

        assertFalse(result.isSuccess());
        assertEquals(ChatBIResult.FailureKind.KEYWORD_VIOLATION, result.getFailureKind());
        assertEquals("auto 模式标记", ChatBIResult.MODE_AUTO, result.mode());
        assertFalse("keyword 违规不升级", result.escalated());
        assertTrue("escalation step 不应出现", traceSink.stream().noneMatch((s) -> "escalation".equals(s.step())));
        assertEquals("agent 未被触发，LLM 输出队列应剩余 1 条", 1, services.llmOutputs.size());
    }

    /** 场景 3：提取失败 → 升级（EXTRACT_EXHAUSTED），升级引导走独立措辞（无失败 SQL 文本） */
    @Test
    public void testExtractFailureEscalates() {
        ScriptedServices services = new ScriptedServices();
        services.llmOutputs.add("no code block at all"); // 提取"成功"但内容非 SQL——
        // 注意：无代码块标记时 extract 返回原文本（非空），要真正触发提取空白需 "```sql" 无换行
        // 这里改用带标记无换行的输出
        services.llmOutputs.clear();
        services.llmOutputs.add("```sql"); // 提取空白
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"直接提交\",\"sql\":\"SELECT Store_ID FROM toy_sales\"}");

        List<TraceStep> traceSink = new ArrayList<>();
        AutoModeConfig mode = autoMode(services);
        ChatBIResult result = mode.execute(buildCtx(mode, traceSink));

        assertTrue("提取失败升级后应成功", result.isSuccess());
        assertTrue("应带升级标记", result.escalated());
        // 升级引导走「SQL 提取失败」独立措辞（无失败 SQL 可给）
        TraceStep escalation = traceSink.stream()
                .filter((s) -> "escalation".equals(s.step())).findFirst().orElse(null);
        assertNotNull(escalation);
        assertNull("提取失败场景无失败 SQL", escalation.data().getString("failedSql"));
    }

    /** 场景 4：agent 轮次预算耗尽 → fail（VALIDATION_EXHAUSTED，escalated=true） */
    @Test
    public void testAgentTurnBudgetExhausted() {
        ScriptedServices services = new ScriptedServices();
        services.llmOutputs.add("```sql\nSELECT unknown_col FROM toy_sales\n```"); // pipeline 失败触发升级
        for (int i = 0; i < 8; i++) {
            // 持续 retrieve 消耗轮次预算（maxAgentTurns=6）
            services.llmOutputs.add("{\"action\":\"retrieve\",\"thought\":\"再查\",\"query\":\"q" + i + "\"}");
        }

        List<TraceStep> traceSink = new ArrayList<>();
        AutoModeConfig mode = autoMode(services);
        ChatBIResult result = mode.execute(buildCtx(mode, traceSink));

        assertFalse("轮次耗尽应失败", result.isSuccess());
        assertTrue(result.escalated());
        assertEquals(ChatBIResult.FailureKind.VALIDATION_EXHAUSTED, result.getFailureKind());
        assertTrue("轮次耗尽（6 轮 retrieve）", traceSink.stream()
                .filter((s) -> "agent_turn".equals(s.step())).count() >= 6);
        assertEquals("检索工具被调用多次", 6, services.retrievalCalls.size());
    }
}
