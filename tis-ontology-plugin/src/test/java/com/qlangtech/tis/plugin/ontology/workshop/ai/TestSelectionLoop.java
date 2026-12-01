/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.aiagent.llm.ITISJsonSchema;
import com.qlangtech.tis.aiagent.llm.LLMOptionParams;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.LLMTool;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.manage.common.ConfigFileContext;
import com.qlangtech.tis.manage.common.HttpUtils;
import com.qlangtech.tis.plugin.llm.TokenUsageSummary;
import com.qlangtech.tis.plugin.ontology.graphrag.GraphRAGService;
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ActionSpec;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ComponentSelection;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.sun.net.httpserver.HttpServer;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * step-12: 选型 tool 循环打桩单测。
 *
 * <p>打桩方式：{@code chatWithTools} 是 final 方法（Mockito 子类 mock maker 不可及），
 * 沿用 TestLLMProviderToolsSmoke（step-04）范式——本地 HttpServer + 预置响应队列
 * 脚本化 LLMProvider，真实走完 Phase 0 请求组装 / messageHistory 序列化 /
 * tool_calls 解析链路；ToolHandler 用 Mockito mock（单测聚焦循环编排，
 * 真实执行已在 TestToolHandler 覆盖）；PromptBuilder 用 mock GraphRAGService +
 * 匿名 collector（TestPromptBuilder 同款）。
 *
 * <p>场景：
 * <ol>
 *   <li>三轮收敛：R1 get_widget_schema → R2 get_variable_schema → R3 最终选型</li>
 *   <li>MAX_TOOL_ROUNDS 用尽 → GenerationException（选型未收敛）</li>
 *   <li>选型含白名单外 impl → GenerationException 且消息含合法清单</li>
 * </ol>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestSelectionLoop {

    private static final Logger logger = LoggerFactory.getLogger(TestSelectionLoop.class);

    private static final String DOMAIN = "order_domain";
    private static final String REQUIREMENT = "我想创建订单系统的可视化报表";

    private static final String OBJECT_TABLE_WIDGET //
            = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget";
    private static final String OBJECT_SET_VARIABLE //
            = "com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable";
    private static final String BOGUS_WIDGET //
            = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.NotExistWidget";

    private static final String STUB_WIDGET_SCHEMA_RESULT = "{\"widget_schema\":true}";
    private static final String STUB_VARIABLE_SCHEMA_RESULT = "{\"variable_schema\":true}";

    // ──────────────────── 脚本化响应（text block） ────────────────────

    private static final String R1_WIDGET_SCHEMA_CALL = """
            {"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[
              {"id":"call_w1","type":"function",
               "function":{"name":"get_widget_schema","arguments":"{\\"impl\\": \\"%s\\"}"}}
            ]},"finish_reason":"tool_calls"}],
            "usage":{"prompt_tokens":100,"completion_tokens":20}}"""
            .formatted(OBJECT_TABLE_WIDGET);

    private static final String R2_VARIABLE_SCHEMA_CALL = """
            {"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[
              {"id":"call_v1","type":"function",
               "function":{"name":"get_variable_schema","arguments":"{\\"impl\\": \\"%s\\"}"}}
            ]},"finish_reason":"tool_calls"}],
            "usage":{"prompt_tokens":200,"completion_tokens":40}}"""
            .formatted(OBJECT_SET_VARIABLE);

    private static final String FINAL_SELECTION = """
            {"components":{"widgets":["%s"],"variables":["%s"],
             "actions":[{"actionName":"create_order","displayName":"创建订单",
                         "objectTypeReference":"Order","ruleType":"CREATE"}]},
             "reasoning":"订单列表展示需对象集变量支撑"}"""
            .formatted(OBJECT_TABLE_WIDGET, OBJECT_SET_VARIABLE);

    /** 最终回答类响应须包 OpenAI 信封（choices[0].message.content），content 走 JSON 字符串转义 */
    private static String envelope(String content) {
        return "{\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":"
                + JSON.toJSONString(content) + "},\"finish_reason\":\"stop\"}],"
                + "\"usage\":{\"prompt_tokens\":50,\"completion_tokens\":30}}";
    }

    // ──────────────────── 打桩 HttpServer ────────────────────

    private static HttpServer server;
    /** 预置响应队列：每收到一个请求弹出一个响应 */
    private static final Deque<String> cannedResponses = new ArrayDeque<>();
    private static final List<String> requestBodies = Collections.synchronizedList(new ArrayList<>());
    private static final AtomicInteger requestCount = new AtomicInteger();

    @BeforeClass
    public static void setup() throws Exception {
        server = HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext("/v1/chat/completions", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            requestBodies.add(new String(body, StandardCharsets.UTF_8));
            requestCount.incrementAndGet();
            String resp = cannedResponses.poll();
            byte[] respBytes = (resp == null ? envelope(FINAL_SELECTION) : resp)
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, respBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(respBytes);
            }
        });
        server.start();
    }

    @AfterClass
    public static void teardown() {
        if (server != null) {
            server.stop(0);
        }
    }

    private static void script(String... responses) {
        cannedResponses.clear();
        for (String r : responses) {
            cannedResponses.add(r);
        }
        requestBodies.clear();
        requestCount.set(0);
    }

    /** step-04 同款最小 StubProvider（打桩到 HTTP 层，真实走 Phase 0 组装链路） */
    private static class StubProvider extends LLMProvider {

        final URL apiUrl;

        StubProvider(URL apiUrl) {
            this.apiUrl = apiUrl;
            this.printLog = false;
            this.maxRetry = 0;
            this.readTimeout = Duration.ofSeconds(10);
        }

        @Override
        protected Logger getLogger() {
            return logger;
        }

        @Override
        protected Integer getMaxTokens() {
            return 1024;
        }

        @Override
        protected void addCustomizeParams(ITISJsonSchema jsonOutput, List<String> systemPrompt,
                                          LLMOptionParams params, List<HttpUtils.PostParam> postParams) {
        }

        @Override
        protected TokenUsageSummary getTokenUsageSummary(JSONObject responseJson) {
            return null;
        }

        @Override
        protected boolean processResponseJson(LLMResponse response, JSONObject responseJson) {
            response.setModel("stub-model");
            response.setToolCalls(parseToolCalls(responseJson));
            return true;
        }

        @Override
        protected StringBuilder getResponseBodyContent(JSONObject responseJson) {
            JSONArray choices = responseJson.getJSONArray("choices");
            if (choices == null || choices.isEmpty()) {
                return new StringBuilder();
            }
            String content = choices.getJSONObject(0).getJSONObject("message").getString("content");
            return new StringBuilder(content == null ? "" : content);
        }

        @Override
        protected Consumer<JSONObject> getDeltaContentConsumer(LLMOptionParams params) {
            return (data) -> {
            };
        }

        @Override
        protected void processErrorResponseBody(int status, java.io.IOException e, JSONObject errBody) {
        }

        @Override
        protected List<ConfigFileContext.Header> appendHeaders() {
            return Collections.emptyList();
        }

        @Override
        protected URL getApiUrl() {
            return apiUrl;
        }

        @Override
        protected String getModel() {
            return "stub-model";
        }

        @Override
        public String getProviderName() {
            return "stub";
        }

        @Override
        public String identityValue() {
            return "stub_provider";
        }

        @Override
        public LLMProvider createConfigInstance() {
            return new StubProvider(getApiUrl());
        }

        @Override
        public boolean isAvailable() {
            return true;
        }
    }

    // ──────────────────── 组装被测对象 ────────────────────

    /** 真实 PromptBuilder（mock 检索 + 匿名 collector，TestPromptBuilder 同款） */
    private static PromptBuilder newPromptBuilder() {
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(new RetrievalResult(
                        "## ObjectType: Order（订单）\n- order_id (STRING, 主键)",
                        List.of("Order", "Customer"),
                        List.of(new LinkerInfo("l", "LINKED_TO", "MANY_TO_ONE", "Order", "cid", "Customer", "cid")),
                        List.of("订单")));
        return new PromptBuilder(
                new OntologyContextRetriever(mockService),
                new WidgetProfileCollector() {
                    @Override
                    public List<WidgetProfile> collect() {
                        return List.of(new WidgetProfile(
                                OBJECT_TABLE_WIDGET, "Object Table", "core-display", "以表格形式展示对象列表"));
                    }
                },
                new VariableProfileCollector() {
                    @Override
                    public List<VariableProfile> collect() {
                        return List.of(new VariableProfile(
                                OBJECT_SET_VARIABLE, VariableType.OBJECT_SET, "对象集合变量", "对象集合类型参数"));
                    }
                });
    }

    private static ToolHandler newMockToolHandler() {
        ToolHandler toolHandler = Mockito.mock(ToolHandler.class);
        Mockito.when(toolHandler.executeTool(
                        Mockito.eq(ToolHandler.TOOL_GET_WIDGET_SCHEMA),
                        Mockito.eq("{\"impl\": \"" + OBJECT_TABLE_WIDGET + "\"}")))
                .thenReturn(STUB_WIDGET_SCHEMA_RESULT);
        Mockito.when(toolHandler.executeTool(
                        Mockito.eq(ToolHandler.TOOL_GET_VARIABLE_SCHEMA),
                        Mockito.eq("{\"impl\": \"" + OBJECT_SET_VARIABLE + "\"}")))
                .thenReturn(STUB_VARIABLE_SCHEMA_RESULT);
        return toolHandler;
    }

    private static WorkshopAIGenerator newGenerator(LLMProvider provider, ToolHandler toolHandler) {
        return new WorkshopAIGenerator(provider, newPromptBuilder(), toolHandler,
                new ComponentSchemaRegistry());
    }

    private static URL stubUrl() {
        try {
            return new URL("http://localhost:" + server.getAddress().getPort() + "/v1/chat/completions");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // ──────────────────── 场景 1：三轮收敛 ────────────────────

    @Test
    public void testSelectionLoopThreeRoundsConverge() {
        script(R1_WIDGET_SCHEMA_CALL, R2_VARIABLE_SCHEMA_CALL, envelope(FINAL_SELECTION));

        ToolHandler toolHandler = newMockToolHandler();
        List<String> progressLogs = new ArrayList<>();
        ComponentSelection selection = newGenerator(new StubProvider(stubUrl()), toolHandler)
                .selectComponents(DOMAIN, REQUIREMENT,
                        (percent, message) -> progressLogs.add(percent + ":" + message));

        // 恰好三轮请求
        Assert.assertEquals("恰好三轮请求", 3, requestCount.get());

        // 选型结果
        Assert.assertEquals(List.of(OBJECT_TABLE_WIDGET), selection.widgetImpls());
        Assert.assertEquals(List.of(OBJECT_SET_VARIABLE), selection.variableImpls());
        Assert.assertEquals(1, selection.actionSpecs().size());
        ActionSpec action = selection.actionSpecs().get(0);
        Assert.assertEquals("create_order", action.actionName());
        Assert.assertEquals("创建订单", action.displayName());
        Assert.assertEquals("Order", action.objectTypeReference());
        Assert.assertEquals(ActionSpec.RuleType.CREATE, action.ruleType());
        Assert.assertFalse("应含选型理由", selection.reasoning().isEmpty());

        // toolHandler 被调用 2 次且参数正确
        Mockito.verify(toolHandler, Mockito.times(1)).executeTool(
                Mockito.eq(ToolHandler.TOOL_GET_WIDGET_SCHEMA),
                Mockito.eq("{\"impl\": \"" + OBJECT_TABLE_WIDGET + "\"}"));
        Mockito.verify(toolHandler, Mockito.times(1)).executeTool(
                Mockito.eq(ToolHandler.TOOL_GET_VARIABLE_SCHEMA),
                Mockito.eq("{\"impl\": \"" + OBJECT_SET_VARIABLE + "\"}"));
        Mockito.verifyNoMoreInteractions(toolHandler);

        // 第 3 轮请求的历史消息累积顺序：system→user→assistant→tool→assistant→tool
        JSONObject round3Req = JSONObject.parseObject(requestBodies.get(2));
        JSONArray messages = round3Req.getJSONArray("messages");
        Assert.assertEquals(6, messages.size());
        Assert.assertEquals("system", messages.getJSONObject(0).getString("role"));
        Assert.assertEquals("user", messages.getJSONObject(1).getString("role"));
        Assert.assertEquals("assistant", messages.getJSONObject(2).getString("role"));
        Assert.assertEquals("tool", messages.getJSONObject(3).getString("role"));
        Assert.assertEquals("assistant", messages.getJSONObject(4).getString("role"));
        Assert.assertEquals("tool", messages.getJSONObject(5).getString("role"));

        // 第 1 组：assistant(tool_calls call_w1) + tool 结果（id 原样回传 + ToolHandler 结果文本）
        JSONObject assistant1 = messages.getJSONObject(2);
        JSONArray calls1 = assistant1.getJSONArray("tool_calls");
        Assert.assertNotNull(calls1);
        Assert.assertEquals("call_w1", calls1.getJSONObject(0).getString("id"));
        JSONObject tool1 = messages.getJSONObject(3);
        Assert.assertEquals("call_w1", tool1.getString("tool_call_id"));
        Assert.assertEquals(STUB_WIDGET_SCHEMA_RESULT, tool1.getString("content"));

        // 第 2 组：assistant(tool_calls call_v1) + tool 结果
        JSONObject assistant2 = messages.getJSONObject(4);
        Assert.assertEquals("call_v1",
                assistant2.getJSONArray("tool_calls").getJSONObject(0).getString("id"));
        JSONObject tool2 = messages.getJSONObject(5);
        Assert.assertEquals("call_v1", tool2.getString("tool_call_id"));
        Assert.assertEquals(STUB_VARIABLE_SCHEMA_RESULT, tool2.getString("content"));

        // system 消息即选型 prompt（含 widget 清单 FQCN）
        Assert.assertTrue("system 消息应含 prompt 全文",
                messages.getJSONObject(0).getString("content").contains(OBJECT_TABLE_WIDGET));

        // 每轮请求都携带 tools 声明
        for (int i = 0; i < requestBodies.size(); i++) {
            JSONObject req = JSONObject.parseObject(requestBodies.get(i));
            Assert.assertNotNull("第 " + (i + 1) + " 轮请求应携带 tools", req.getJSONArray("tools"));
        }

        // 进度回调：tool 轮回传获取 schema 进度，收敛时 100%
        Assert.assertFalse("应回传进度", progressLogs.isEmpty());
        Assert.assertTrue("首条进度应说明正在获取 widget schema: " + progressLogs.get(0),
                progressLogs.get(0).contains("get_widget_schema"));
        Assert.assertTrue("末条进度应为 100% 收敛: " + progressLogs.get(progressLogs.size() - 1),
                progressLogs.get(progressLogs.size() - 1).startsWith("100:"));
    }

    // ──────────────────── 场景 2：轮次上限 ────────────────────

    @Test
    public void testMaxToolRoundsExhausted() {
        // 9 个连发 tool_calls 响应 > MAX_TOOL_ROUNDS(8)
        String[] endless = new String[9];
        for (int i = 0; i < endless.length; i++) {
            endless[i] = R1_WIDGET_SCHEMA_CALL;
        }
        script(endless);

        try {
            newGenerator(new StubProvider(stubUrl()), newMockToolHandler())
                    .selectComponents(DOMAIN, REQUIREMENT, null);
            Assert.fail("超过 MAX_TOOL_ROUNDS 应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("异常消息应含'选型未收敛': " + e.getMessage(),
                    e.getMessage().contains("选型未收敛"));
            Assert.assertTrue("异常消息应含轮次上限 8: " + e.getMessage(),
                    e.getMessage().contains("8"));
        }
        // 第 8 轮后终止，不再发第 9 个请求
        Assert.assertEquals(8, requestCount.get());
    }

    // ──────────────────── 场景 3：白名单外 impl ────────────────────

    @Test
    public void testIllegalImplInSelection() {
        String illegalSelection = """
                {"components":{"widgets":["%s"],"variables":["%s"],
                 "actions":[]},
                 "reasoning":"幻觉测试"}"""
                .formatted(BOGUS_WIDGET, OBJECT_SET_VARIABLE);
        script(envelope(illegalSelection));

        ToolHandler toolHandler = Mockito.mock(ToolHandler.class);
        try {
            newGenerator(new StubProvider(stubUrl()), toolHandler)
                    .selectComponents(DOMAIN, REQUIREMENT, null);
            Assert.fail("白名单外 impl 应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("错误消息应含非法 impl: " + e.getMessage(),
                    e.getMessage().contains("NotExistWidget"));
            Assert.assertTrue("错误消息应列出合法清单: " + e.getMessage(),
                    e.getMessage().contains(OBJECT_TABLE_WIDGET));
            Assert.assertTrue("错误消息应含 variable 合法清单: " + e.getMessage(),
                    e.getMessage().contains(OBJECT_SET_VARIABLE));
        }
        // 白名单校验在 tool 执行前拦截：本轮无 tool 调用
        Mockito.verifyNoInteractions(toolHandler);
    }

    // ──────────────────── SelectionJsonParser 单测 ────────────────────

    @Test
    public void testParseMarkdownWrappedContent() {
        // 模型可能用 ```json ... ``` 包裹最终回答
        PromptBuilder.SystemPromptBundle bundle = newPromptBuilder().buildSelectionPrompt(DOMAIN, REQUIREMENT);
        String wrapped = "```json\n" + FINAL_SELECTION + "\n```";
        ComponentSelection selection = new SelectionJsonParser().parse(wrapped, bundle);
        Assert.assertEquals(List.of(OBJECT_TABLE_WIDGET), selection.widgetImpls());
        Assert.assertEquals(List.of(OBJECT_SET_VARIABLE), selection.variableImpls());
        Assert.assertEquals(1, selection.actionSpecs().size());
    }

    @Test
    public void testParseMissingComponents() {
        PromptBuilder.SystemPromptBundle bundle = newPromptBuilder().buildSelectionPrompt(DOMAIN, REQUIREMENT);
        try {
            new SelectionJsonParser().parse("{\"reasoning\":\"缺少 components\"}", bundle);
            Assert.fail("缺 components 应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue(e.getMessage().contains("components"));
        }
    }

    @Test
    public void testParseNotJsonContent() {
        PromptBuilder.SystemPromptBundle bundle = newPromptBuilder().buildSelectionPrompt(DOMAIN, REQUIREMENT);
        try {
            new SelectionJsonParser().parse("我觉得应该用表格", bundle);
            Assert.fail("非 JSON 回答应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue(e.getMessage().contains("JSON"));
        }
    }

    @Test
    public void testParseActionProblemsAggregated() {
        PromptBuilder.SystemPromptBundle bundle = newPromptBuilder().buildSelectionPrompt(DOMAIN, REQUIREMENT);
        // 聚合校验：actionName 非 snake_case + ruleType 非法 + OT 不在复用清单 + displayName 缺失
        String badActions = """
                {"components":{"widgets":["%s"],"variables":["%s"],
                 "actions":[{"actionName":"Create-Order","displayName":"",
                             "objectTypeReference":"Product","ruleType":"UPSERT"}]},
                 "reasoning":"多问题聚合"}"""
                .formatted(OBJECT_TABLE_WIDGET, OBJECT_SET_VARIABLE);
        try {
            new SelectionJsonParser().parse(badActions, bundle);
            Assert.fail("action 多项非法应抛 GenerationException");
        } catch (GenerationException e) {
            String msg = e.getMessage();
            Assert.assertTrue("应报 actionName 规范: " + msg, msg.contains("snake_case"));
            Assert.assertTrue("应报 ruleType 合法取值: " + msg, msg.contains("UPSERT"));
            Assert.assertTrue("应报 OT 不在复用清单: " + msg, msg.contains("Product"));
            Assert.assertTrue("应报 displayName 缺失: " + msg, msg.contains("displayName"));
            // 合法清单三份齐全
            Assert.assertTrue(msg.contains(OBJECT_TABLE_WIDGET));
            Assert.assertTrue(msg.contains(OBJECT_SET_VARIABLE));
            Assert.assertTrue("应含本批复用 OT 清单: " + msg, msg.contains("Order"));
        }
    }

    @Test
    public void testParseActionsOmittedDefaultsToEmpty() {
        PromptBuilder.SystemPromptBundle bundle = newPromptBuilder().buildSelectionPrompt(DOMAIN, REQUIREMENT);
        // 需求未提数据操作 → actions 缺省/为空数组均合法
        String noActions = """
                {"components":{"widgets":["%s"],"variables":["%s"]}}"""
                .formatted(OBJECT_TABLE_WIDGET, OBJECT_SET_VARIABLE);
        ComponentSelection selection = new SelectionJsonParser().parse(noActions, bundle);
        Assert.assertTrue(selection.actionSpecs().isEmpty());
        // reasoning 缺省空串
        Assert.assertEquals("", selection.reasoning());
    }

    @Test
    public void testParseEmptyImplArrays() {
        PromptBuilder.SystemPromptBundle bundle = newPromptBuilder().buildSelectionPrompt(DOMAIN, REQUIREMENT);
        // 空数组结构合法（是否业务可用由后续生成轮决定，解析层不拦）
        String empty = "{\"components\":{\"widgets\":[],\"variables\":[],\"actions\":[]},\"reasoning\":\"r\"}";
        ComponentSelection selection = new SelectionJsonParser().parse(empty, bundle);
        Assert.assertTrue(selection.widgetImpls().isEmpty());
        Assert.assertTrue(selection.variableImpls().isEmpty());
    }

    // ──────────────────── 消息组装冒烟（循环协议依赖） ────────────────────

    @Test
    public void testNullCallbackAccepted() {
        // cb 为 null 是合法场景（不关心进度），不应 NPE
        script(envelope(FINAL_SELECTION));
        ComponentSelection selection = newGenerator(new StubProvider(stubUrl()), newMockToolHandler())
                .selectComponents(DOMAIN, REQUIREMENT, null);
        Assert.assertEquals(1, requestCount.get());
        Assert.assertEquals(List.of(OBJECT_TABLE_WIDGET), selection.widgetImpls());
    }
}
