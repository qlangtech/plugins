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

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.graphrag.GraphRAGService;
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ComponentSelection;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.TimeSeriesSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.trigger.util.JsonUtil;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;

/**
 * step-16: 生成主循环打桩单测。
 *
 * <p>打桩方式：{@code chatJson} 5 参重载是<b>非 final</b> 方法（区别于 final 的
 * chatWithTools），Mockito 直接 stub LLMProvider 即可脚本化响应序列并捕获每轮 prompt；
 * 真实 Provider 侧的 schema 增强逻辑（chatJson 的 prompt 增强 + JSON 解析）已在
 * tis-solr 侧覆盖，这里只验证循环编排。
 *
 * <p>实例 JSON 复用 step-13 的 round-trip 样例（sample/*.flat.json），真实走
 * FlatJsonToTisConverter → AttrValMap → createDescribable 管线，故需 TIS 运行期
 * + IPluginContext 上下文（守卫同 {@link TestComponentSchemaRegistry}）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestGenerationLoop {

    private static final String AI_TEST_DOMAIN = "ai_test_domain";
    private static final String AI_TEST_MODULE = "ai_test_module";

    private static final String OBJECT_TABLE_WIDGET //
            = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget";
    private static final String OBJECT_SET_VARIABLE //
            = "com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable";
    private static final String TIME_SERIES_SET_VARIABLE //
            = "com.qlangtech.tis.plugin.ontology.workshop.model.variable.TimeSeriesSetVariable";

    private static final String REQUIREMENT = "我想创建订单系统的可视化报表";


    /** descriptor 扫描是否可用（惰性物化在 try 内，异常漏成跳过而非失败） */
    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            return tis != null //
                    && !Objects.requireNonNull(tis.getDescriptorList(IWorkshopWidget.class)).isEmpty();
        } catch (Throwable t) {
            return false;
        }
    }

    @Before
    public void setUp() {
        if (!tisDescriptorReachable()) {
            return;
        }
        PartialSettedPluginContext pluginContext = new PartialSettedPluginContext();
        DefaultContext turbieContext = new DefaultContext();
        UploadPluginMeta.putPluginMeta(turbieContext, UploadPluginMeta.parse("widget:require,"
                + NAME_ONTOLOGY_DOMAIN + "_" + AI_TEST_DOMAIN
                + "," + KEY_WORKSHOP + "_" + AI_TEST_MODULE));
        pluginContext.setContext(turbieContext);
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        IPluginContext.setPluginContext(null);
    }

    // ──────────────────── 样例 JSON（复用 step-13 round-trip 资源） ────────────────────

    private static JSONObject sample(String fileName) {
        return JsonUtil.loadJSON(TestGenerationLoop.class, fileName);
    }

    private static String variableJson(String name) {
        JSONObject json = sample("sample/object-set-variable.flat.json");
        json.getJSONObject("vals").put("name", name);
        return json.toJSONString();
    }

    private static String widgetJson(String objectSetVar) {
        JSONObject json = sample("sample/object-table-widget.flat.json");
        json.getJSONObject("vals").put("objectSetVar", objectSetVar);
        return json.toJSONString();
    }

    // ──────────────────── 打桩组件 ────────────────────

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

    /** Mockito 直接 stub 非 final 的 chatJson 5 参重载：脚本化内容队列 + 逐轮捕获 prompt */
    private static LLMProvider mockProvider(Deque<String> contents, List<String> capturedPrompts) {
        LLMProvider provider = Mockito.mock(LLMProvider.class);
        Mockito.when(provider.chatJson(Mockito.any(), Mockito.any(), Mockito.any(),
                        Mockito.any(), Mockito.any()))
                .thenAnswer((inv) -> {
                    UserPrompt prompt = inv.getArgument(1);
                    capturedPrompts.add(prompt.getPrompt());
                    LLMProvider.LLMResponse resp = new LLMProvider.LLMResponse(null);
                    String content = contents.poll();
                    resp.setSuccess(true);
                    resp.setModel("stub-model");
                    resp.setContent(content == null ? "{}" : content);
                    return resp;
                });
        return provider;
    }

    private static WorkshopAIGenerator newGenerator(LLMProvider provider) {
        return new WorkshopAIGenerator(provider, newPromptBuilder(),
                Mockito.mock(ToolHandler.class), new ComponentSchemaRegistry());
    }

    private static ComponentSelection selection2Vars1Widget() {
        // record 字段序：widgetImpls, variableImpls, actionSpecs, reasoning
        // actionSpecs 留空：完整 Action 生成需要真实本体盘上状态（TestActionGeneration 单独覆盖）
        return new ComponentSelection(
                List.of(OBJECT_TABLE_WIDGET),
                List.of(OBJECT_SET_VARIABLE, OBJECT_SET_VARIABLE),
                List.of(),
                "订单列表展示需对象集变量支撑");
    }

    // ──────────────────── 场景 1：2 变量 + 1 widget，顺序与池传递 ────────────────────

    @Test
    public void testGenerationOrderAndIdentityPool() {
        Deque<String> contents = new ArrayDeque<>(List.of(
                variableJson("order_objects"),
                variableJson("customer_objects"),
                widgetJson("order_objects")));
        List<String> prompts = new ArrayList<>();
        List<String> progressLogs = new ArrayList<>();

        GenerationBatch batch = newGenerator(mockProvider(contents, prompts))
                .generateInstances(selection2Vars1Widget(), REQUIREMENT,
                        List.of("Order"), AI_TEST_DOMAIN, Map.of(), Set.of(),
                        (percent, message) -> progressLogs.add(percent + ":" + message));

        // 批产物
        Assert.assertEquals(2, batch.variables().size());
        Assert.assertEquals(List.of("order_objects", "customer_objects"),
                batch.variables().stream().map((v) -> v.name).collect(java.util.stream.Collectors.toList()));
        Assert.assertEquals(1, batch.widgets().size());
        Assert.assertEquals("订单列表", batch.widgets().get(0).title);
        Assert.assertEquals(ObjectTableWidget.class, batch.widgets().get(0).getClass());
        // 生成顺序：V → V → W（3 轮 chatJson）
        Assert.assertEquals(3, prompts.size());

        // identity 池传递：第 2 个变量的 prompt 已含第 1 个变量名；widget prompt 含全部变量名
        Assert.assertTrue("变量 2 的 prompt 应含变量 1 的名字（防重名池）: " + prompts.get(1),
                prompts.get(1).contains("order_objects"));
        Assert.assertTrue("widget prompt 应含全部变量 identity 池: " + prompts.get(2),
                prompts.get(2).contains("order_objects")
                        && prompts.get(2).contains("customer_objects"));
        Assert.assertFalse("变量 1 的 prompt 不应含尚未生成的变量名",
                prompts.get(0).contains("customer_objects"));

        // 进度：每实例一个节点，percent 按比例推进，末点 100
        Assert.assertEquals(3, progressLogs.size());
        Assert.assertTrue(progressLogs.get(0).startsWith("33:已生成变量 order_objects(1/3)"));
        Assert.assertTrue(progressLogs.get(1).startsWith("66:已生成变量 customer_objects(2/3)"));
        Assert.assertTrue(progressLogs.get(2).startsWith("100:已生成 widget 订单列表(3/3)"));
    }

    // ──────────────────── 场景 2：校验失败回喂修复 ────────────────────

    @Test
    public void testFixLoopAppendsErrorsThenConverges() {
        Deque<String> contents = new ArrayDeque<>(List.of(
                variableJson("order_objects"),
                // widget 首答绑定悬空变量 → 校验失败
                widgetJson("ghost_var"),
                // 回喂后修正
                widgetJson("order_objects")));
        List<String> prompts = new ArrayList<>();

        GenerationBatch batch = newGenerator(mockProvider(contents, prompts))
                .generateInstances(
                        new ComponentSelection(List.of(OBJECT_TABLE_WIDGET), List.of(OBJECT_SET_VARIABLE),
                                List.of(), "r"),
                        REQUIREMENT, List.of("Order"), AI_TEST_DOMAIN, Map.of(), Set.of(), null);

        Assert.assertEquals("修复后应收敛", 1, batch.widgets().size());
        Assert.assertEquals("order_objects",
                ((ObjectTableWidget) batch.widgets().get(0)).objectSetVar);

        // 第二轮 prompt 必须携带第一轮的错误文本（悬空引用消息指向字段与变量）
        Assert.assertEquals(3, prompts.size());
        String fixPrompt = prompts.get(2);
        Assert.assertTrue("回喂 prompt 应含修复指令: " + fixPrompt,
                fixPrompt.contains("上一次输出的问题"));
        Assert.assertTrue("回喂 prompt 应含具体错误（悬空引用 + 字段定位）: " + fixPrompt,
                fixPrompt.contains("ghost_var") && fixPrompt.contains("objectSetVar"));
    }

    /**
     * 跨实例重名在肇事实例的修复环内修复（累积 identity 池）：变量 2 首答与变量 1 同名
     * → identity 校验报重名 → 回喂后改名。
     */
    @Test
    public void testVariableNameDupAcrossInstancesRepaired() {
        Deque<String> contents = new ArrayDeque<>(List.of(
                variableJson("order_objects"),
                variableJson("order_objects"),  // 与变量 1 重名 → 池撞名
                variableJson("customer_objects")));
        List<String> prompts = new ArrayList<>();

        GenerationBatch batch = newGenerator(mockProvider(contents, prompts))
                .generateInstances(
                        new ComponentSelection(List.of(), List.of(OBJECT_SET_VARIABLE, OBJECT_SET_VARIABLE),
                                List.of(), "r"),
                        REQUIREMENT, List.of("Order"), AI_TEST_DOMAIN, Map.of(), Set.of(), null);

        Assert.assertEquals(List.of("order_objects", "customer_objects"),
                batch.variables().stream().map((v) -> v.name).collect(java.util.stream.Collectors.toList()));
        // 变量 2 的修复 prompt 含重名错误
        Assert.assertTrue("修复 prompt 应含重名错误: " + prompts.get(2),
                prompts.get(2).contains("重名") && prompts.get(2).contains("order_objects"));
    }

    // ──────────────────── 场景 3：修复环用尽 ────────────────────

    @Test
    public void testMaxFixRoundsExhausted() {
        // 永远绑定悬空变量 → 1 次首答 + 3 次修复全部失败
        Deque<String> contents = new ArrayDeque<>(List.of(
                widgetJson("ghost_a"), widgetJson("ghost_b"),
                widgetJson("ghost_c"), widgetJson("ghost_d")));
        List<String> prompts = new ArrayList<>();

        try {
            newGenerator(mockProvider(contents, prompts))
                    .generateInstances(
                            new ComponentSelection(List.of(OBJECT_TABLE_WIDGET), List.of(),
                                    List.of(), "r"),
                            REQUIREMENT, List.of("Order"), AI_TEST_DOMAIN, Map.of(), Set.of(), null);
            Assert.fail("修复环用尽应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("异常消息应含重试次数: " + e.getMessage(),
                    e.getMessage().contains("重试 3 次"));
            Assert.assertTrue("异常消息应含 impl: " + e.getMessage(),
                    e.getMessage().contains(OBJECT_TABLE_WIDGET));
        }
        Assert.assertEquals("恰好 1 + MAX_FIX_ROUNDS 轮调用", 4, prompts.size());
    }

    // ──────────────────── 场景 4：LLM 调用失败直接抛 ────────────────────

    @Test
    public void testLlmCallFailureThrowsImmediately() {
        LLMProvider provider = Mockito.mock(LLMProvider.class);
        Mockito.when(provider.chatJson(Mockito.any(), Mockito.any(), Mockito.any(),
                        Mockito.any(), Mockito.any()))
                .thenAnswer((inv) -> {
                    LLMProvider.LLMResponse resp = new LLMProvider.LLMResponse(null);
                    resp.setSuccess(false);
                    resp.setErrorMessage("quota exceeded");
                    return resp;
                });

        try {
            newGenerator(provider)
                    .generateInstances(
                            new ComponentSelection(List.of(), List.of(OBJECT_SET_VARIABLE), List.of(), "r"),
                            REQUIREMENT, List.of("Order"), AI_TEST_DOMAIN, Map.of(), Set.of(), null);
            Assert.fail("LLM 调用失败应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("异常应含失败原因与 impl: " + e.getMessage(),
                    e.getMessage().contains("quota exceeded") && e.getMessage().contains(OBJECT_SET_VARIABLE));
        }
    }

    // ──────────────────── 场景 5：空选型 / profile 缺失 ────────────────────

    @Test
    public void testEmptySelectionRejected() {
        try {
            newGenerator(mockProvider(new ArrayDeque<>(), new ArrayList<>()))
                    .generateInstances(new ComponentSelection(List.of(), List.of(), List.of(), "r"),
                            REQUIREMENT, List.of(), AI_TEST_DOMAIN, Map.of(), Set.of(), null);
            Assert.fail("空选型应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue(e.getMessage().contains("选型清单为空"));
        }
    }

    @Test
    public void testUnknownImplProfileRejected() {
        // 选型里出现 profile 清单外的 impl（collect 只产 1 个 widget profile）→ fail fast
        try {
            newGenerator(mockProvider(new ArrayDeque<>(), new ArrayList<>()))
                    .generateInstances(
                            new ComponentSelection(List.of(TIME_SERIES_SET_VARIABLE /* 这是 variable impl，冒充 widget */),
                                    List.of(), List.of(), "r"),
                            REQUIREMENT, List.of(), AI_TEST_DOMAIN, Map.of(), Set.of(), null);
            Assert.fail("profile 缺失应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("应报 widget impl 不在 profile 清单: " + e.getMessage(),
                    e.getMessage().contains("不在 profile 清单内"));
        }
    }

    // ──────────────────── 场景 6：存量上下文（增量生成） ────────────────────

    @Test
    public void testExistingContextWiredIntoPools() {
        Deque<String> contents = new ArrayDeque<>(List.of(variableJson("new_objects")));
        List<String> prompts = new ArrayList<>();

        Map<String, VariableType> existingVars = new LinkedHashMap<>();
        existingVars.put("legacy_objects", VariableType.OBJECT_SET);

        GenerationBatch batch = newGenerator(mockProvider(contents, prompts))
                .generateInstances(
                        new ComponentSelection(List.of(), List.of(OBJECT_SET_VARIABLE), List.of(), "r"),
                        REQUIREMENT, List.of("Order"), AI_TEST_DOMAIN, existingVars, Set.of("legacy_widget"), null);

        Assert.assertEquals(1, batch.variables().size());
        // 存量变量进入 prompt 池（可绑定 + 防重名）
        Assert.assertTrue("prompt 应含存量变量名: " + prompts.get(0),
                prompts.get(0).contains("legacy_objects"));
    }
}
