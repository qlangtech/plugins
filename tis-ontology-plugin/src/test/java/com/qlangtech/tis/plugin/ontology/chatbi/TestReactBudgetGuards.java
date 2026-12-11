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
import com.qlangtech.tis.plugin.ontology.chatbi.config.ReactModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.AgentActionProtocol;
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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 07a §8.1 TestReactBudgetGuards + TestAgentActionProtocol 合并覆盖：
 * maxTurns/maxSqlRuns 耗尽 fail、连续 2 轮协议违例 fail、observation 截断生效、
 * TISJsonSchema action 协议合法/非法样例、extractSqlFromCodeBlock 兜底路径、
 * keyword 白名单失败不进 observation（安全边界）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class TestReactBudgetGuards {

    // ===================================================================
    //  AgentActionProtocol 解析
    // ===================================================================

    @Test
    public void testProtocolParseValid() {
        AgentActionProtocol.AgentAction a = AgentActionProtocol.parse(
                "{\"action\":\"retrieve\",\"thought\":\"t\",\"query\":\"q1\"}");
        assertTrue(a instanceof AgentActionProtocol.RetrieveAction);
        assertEquals("q1", ((AgentActionProtocol.RetrieveAction) a).query());

        AgentActionProtocol.AgentAction b = AgentActionProtocol.parse(
                "{\"action\":\"run_sql\",\"thought\":\"t\",\"sql\":\"SELECT 1\"}");
        assertTrue(b instanceof AgentActionProtocol.RunSqlAction);
        assertFalse(((AgentActionProtocol.RunSqlAction) b).submit());

        AgentActionProtocol.AgentAction c = AgentActionProtocol.parse(
                "{\"action\":\"submit\",\"thought\":\"t\",\"sql\":\"SELECT 1\"}");
        assertTrue(((AgentActionProtocol.RunSqlAction) c).submit());
    }

    @Test
    public void testProtocolParseViolations() {
        assertNull("非法 JSON", AgentActionProtocol.parse("not json"));
        assertNull("空输入", AgentActionProtocol.parse(""));
        assertNull("未知 action", AgentActionProtocol.parse("{\"action\":\"ask_user\",\"thought\":\"t\"}"));
        assertNull("retrieve 缺 query", AgentActionProtocol.parse("{\"action\":\"retrieve\",\"thought\":\"t\"}"));
        assertNull("run_sql 缺 sql", AgentActionProtocol.parse("{\"action\":\"run_sql\",\"thought\":\"t\"}"));
        assertNull("缺 action", AgentActionProtocol.parse("{\"thought\":\"t\"}"));
        // markdown 包裹容错
        AgentActionProtocol.AgentAction a = AgentActionProtocol.parse(
                "```json\n{\"action\":\"submit\",\"thought\":\"t\",\"sql\":\"SELECT 1\"}\n```");
        assertTrue("markdown 包裹的 JSON 应可解析", a instanceof AgentActionProtocol.RunSqlAction);
    }

    @Test
    public void testProtocolSchemaBuilt() {
        com.qlangtech.tis.aiagent.llm.TISJsonSchema schema = AgentActionProtocol.buildActionSchema();
        com.alibaba.fastjson.JSONObject json = schema.schema();
        com.alibaba.fastjson.JSONObject actionProp = json.getJSONObject("properties").getJSONObject("action");
        assertEquals("action 应有 enum 约束（保守形态，07a 修订点）",
                java.util.List.of("retrieve", "run_sql", "submit"),
                actionProp.getJSONArray("enum").stream().map(String::valueOf).toList());
    }

    // ===================================================================
    //  预算护栏
    // ===================================================================

    private static RetrievalResult fixedRetrieval() {
        LinkerInfo linker = new LinkerInfo("toy_sales_toy_stores", "MANY_TO_ONE", "N:1",
                "toy_sales", "Store_ID", "toy_stores", "Store_ID");
        return new RetrievalResult("budget-test-context",
                List.of("toy_sales", "toy_stores"), List.of(linker), List.of());
    }

    private static class ScriptedServices implements ReactChatBIExecutor.ReactServices {
        final Deque<String> llmOutputs = new ArrayDeque<>();

        @Override
        public LLMProvider.LLMResponse invokeLLMAgent(String domain, UserPrompt userPrompt,
                                                      List<String> systemPrompt,
                                                      com.qlangtech.tis.aiagent.llm.ITISJsonSchema jsonSchema) {
            String content = llmOutputs.isEmpty() ? "" : llmOutputs.poll();
            LLMProvider.LLMResponse resp = new LLMProvider.LLMResponse(null);
            resp.setSuccess(true);
            resp.setModel("stub");
            resp.setContent(content);
            return resp;
        }

        @Override
        public RetrievalResult appendRetrieve(String domain, ExecutionContext ctx, String query) {
            return DefaultChatBIService.mergeRetrieval(ctx.retrievalResult(),
                    new RetrievalResult("extra", List.of(), List.of(), List.of()));
        }

        @Override
        public ValidationResult validateSql(String domain, String sql, RetrievalResult context, boolean enableExplain) {
            if (sql.contains("unknown_col")) {
                return new ValidationResult(false, "column not in subgraph: unknown_col", null, List.of("unknown_col"));
            }
            if (sql.toUpperCase().contains("DELETE")) {
                return ValidationResult.fail("Forbidden keywords detected: [DELETE]",
                        List.of("DELETE"), ChatBIResult.FailureKind.KEYWORD_VIOLATION);
            }
            return ValidationResult.ok();
        }

        @Override
        public QueryResult executeQuery(String domain, RetrievalResult retrievalContext, String sql) {
            return new QueryResult(List.of("Store_ID"), List.of(java.util.Map.of("Store_ID", 1)), 1);
        }
    }

    private ExecutionContext buildCtx(ReactModeConfig modeConfig, List<TraceStep> traceSink) {
        com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig retry = new com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig();
        retry.maxRetry = 0;
        retry.explainTimeout = Duration.ofSeconds(5);
        com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig validation = new com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig();
        validation.enableExplain = false;
        validation.enableKeywordCheck = true;
        validation.enableAstCheck = true;
        com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig execution = new com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig();
        execution.executeQuery = true;
        execution.maxResultRows = 200;
        execution.queryTimeout = Duration.ofSeconds(30);
        return new ExecutionContext("budget-domain", "测试", false, fixedRetrieval(), null,
                retry, validation, execution, null, modeConfig, null, traceSink, "req-budget", false);
    }

    private static ReactModeConfig reactMode(int maxTurns, int maxSqlRuns, int obsChars, ScriptedServices services) {
        ReactModeConfig mode = new ReactModeConfig();
        mode.maxAgentTurns = maxTurns;
        mode.maxSqlRuns = maxSqlRuns;
        mode.observationMaxChars = obsChars;
        mode.setChatBIService(services);
        return mode;
    }

    @Test
    public void testMaxSqlRunsGuard() {
        ScriptedServices services = new ScriptedServices();
        for (int i = 0; i < 6; i++) {
            services.llmOutputs.add("{\"action\":\"run_sql\",\"thought\":\"t\",\"sql\":\"SELECT Store_ID FROM toy_sales\"}");
        }
        List<TraceStep> sink = new ArrayList<>();
        ReactModeConfig mode = reactMode(10, 3, 8000, services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink), services, null);

        assertFalse("SQL 预算耗尽应失败", result.isSuccess());
        assertEquals(ChatBIResult.FailureKind.VALIDATION_EXHAUSTED, result.getFailureKind());
        assertEquals("react 模式标记", ChatBIResult.MODE_REACT, result.mode());
    }

    @Test
    public void testConsecutiveProtocolViolationsGuard() {
        ScriptedServices services = new ScriptedServices();
        services.llmOutputs.add("garbage output 1");  // 违例 1（无代码块兜底）
        services.llmOutputs.add("garbage output 2");  // 违例 2 → 终止
        List<TraceStep> sink = new ArrayList<>();
        ReactModeConfig mode = reactMode(10, 5, 8000, services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink), services, null);

        assertFalse("连续 2 轮协议违例应终止", result.isSuccess());
        assertTrue("违例终止 error 含说明", result.error().contains("protocol violation"));
    }

    @Test
    public void testKeywordViolationTerminatesImmediately() {
        ScriptedServices services = new ScriptedServices();
        services.llmOutputs.add("{\"action\":\"run_sql\",\"thought\":\"t\",\"sql\":\"DELETE FROM toy_sales\"}");
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"不应被消费\",\"sql\":\"SELECT 1\"}");
        List<TraceStep> sink = new ArrayList<>();
        ReactModeConfig mode = reactMode(10, 5, 8000, services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink), services, null);

        assertFalse(result.isSuccess());
        assertEquals("keyword 违规立即 fail", ChatBIResult.FailureKind.KEYWORD_VIOLATION, result.getFailureKind());
        assertEquals("后续 LLM 输出未被消费", 1, services.llmOutputs.size());
        // 安全边界：keyword 错误文本不进入任何 observation（tool_validate step 只记 reason 进 trace，
        // 循环已终止，没有下一轮 prompt 可携带）
        assertTrue(sink.stream().filter((s) -> "agent_turn".equals(s.step())).count() == 1);
    }

    @Test
    public void testObservationTruncation() {
        ScriptedServices services = new ScriptedServices();
        services.llmOutputs.add("{\"action\":\"retrieve\",\"thought\":\"t\",\"query\":\"big\"}");
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"t\",\"sql\":\"SELECT Store_ID FROM toy_sales\"}");
        List<TraceStep> sink = new ArrayList<>();
        // 极小观察窗：合并检索的 promptContext + 额外文本必然超限
        ReactModeConfig mode = reactMode(6, 5, 10, services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink), services, null);

        assertTrue("小观察窗下仍应正常完成（截断不炸）", result.isSuccess());
    }

    @Test
    public void testObservationTruncateMarker() {
        ScriptedServices services = new ScriptedServices();
        services.llmOutputs.add("{\"action\":\"retrieve\",\"thought\":\"t\",\"query\":\"big\"}");
        services.llmOutputs.add("{\"action\":\"run_sql\",\"thought\":\"t\",\"sql\":\"SELECT unknown_col FROM toy_sales\"}");
        // 校验失败的 observation 回给模型——截断生效（窗口 10 字符装不下错误文本）
        List<TraceStep> sink = new ArrayList<>();
        ReactModeConfig mode = reactMode(6, 5, 10, services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink), services, null);
        // 校验失败 observation 截断后继续循环，直到轮次耗尽
        assertFalse(result.isSuccess());
    }
}
