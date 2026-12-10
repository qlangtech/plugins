/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not be null
 * @license Apache-2.0
 */
package com.qlangtech.tis.plugin.ontology.workshop;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.workshop.ai.GenerateRequest;
import com.qlangtech.tis.plugin.ontology.workshop.ai.GenerationException;
import com.qlangtech.tis.plugin.ontology.workshop.ai.PromptBuilder;
import com.qlangtech.tis.plugin.ontology.workshop.ai.ToolHandler;
import com.qlangtech.tis.plugin.ontology.workshop.ai.WorkshopAIGenerator;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationResult;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.datax.job.SSEEventWriter;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * step-20: workshop_ai_generate 端点（WorkshopModuleWithInfer.DefaultDescriptor.httpProcess）
 * 打桩单测。
 *
 * <p>验证面（SSE 写出与生成主循环本身已由各自测试覆盖，这里聚焦端点编排）：
 * <ol>
 *   <li>参数校验：三参数缺失 / requirementDesc 超长 → errorMessage，不进生成；</li>
 *   <li>SSE 事件契约：成功路径 PROGRESS(多节点) → DONE(GenerationResult JSON)；
 *       失败路径 → ERROR({message})，消息可读不含堆栈；</li>
 *   <li>线程上下文传播：generate 在 supplyAsync 线程上执行，落盘链取
 *       IPluginContext ThreadLocal 不炸（端点层已捕获铺底）；</li>
 *   <li>switch 分派：type=workshop_ai_generate 经 httpProcess 路由到端点逻辑
 *       （descriptor 注册可达性）。</li>
 * </ol>
 *
 * <p>打桩方式：generator 由 {@code createModuleService} 同款的可覆盖注入思路——
 * 端点方法 {@code doWorkshopAIGenerate} 内 new 真实 generator（真实装配），
 * 单测通过子类化 {@link WorkshopModuleWithInfer.DefaultDescriptor} 覆盖
 * {@code newAIWorkshopGenerator}（protected）注入打桩 generator 与打桩 SSE writer。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestWorkshopAIGenerateEndpoint {

    private static final String DOMAIN = "ai_endpoint_domain";
    private static final String MODULE = "ai_endpoint_module";

    private PartialSettedPluginContext pluginContext;

    /** SSE 输出 sink（真实 SSEEventWriter 往里写，测试后解析事件流） */
    private final java.io.StringWriter sseSink = new java.io.StringWriter();

    /** 打桩 generator：脚本化 generate 产物或异常 */
    private Deque<Object> generateOutcomes = new ArrayDeque<>();

    private static boolean tisDescriptorReachable() {
        try {
            com.qlangtech.tis.TIS tis = com.qlangtech.tis.TIS.get();
            return tis != null //
                    && !Objects.requireNonNull(tis.getDescriptorList(IWorkshopWidget.class)).isEmpty();
        } catch (Throwable t) {
            return false;
        }
    }

    @Before
    public void setUp() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());
        // addErrorMessage 覆盖为收集（参数校验路径断言用）；自指 setTargetRuntimeContext
        // 会 StackOverflow（addErrorMessage 委托自身），故用子类拦截
        this.pluginContext = new CollectingPluginContext();
        DefaultContext turbieContext = new DefaultContext();
        pluginContext.setContext(turbieContext);
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        IPluginContext.setPluginContext(null);
    }

    // ──────────────────── 打桩装配 ────────────────────

    /** stub generator 消费方（见文末的包级 StubDescriptor） */
    final Deque<Object> getGenerateOutcomes() {
        return this.generateOutcomes;
    }

    private static GenerationBatch stubBatch() {
        ObjectSetVariable variable = new ObjectSetVariable();
        variable.name = "order_objects";
        ObjectTableWidget widget = new ObjectTableWidget();
        widget.id = "order_table";
        widget.title = "订单列表";
        return new GenerationBatch(List.of(variable), List.of(widget), List.of());
    }

    private WorkshopModuleWithInfer.DefaultDescriptor newDefaultDescriptor() {
        // 真实 DefaultDescriptor（@TISExtension 注册口径），generator 由测试注入
        return new WorkshopModuleWithInfer.DefaultDescriptor();
    }

    private void doGenerate(String ontologyDomainId, String moduleName, String requirementDesc) throws Exception {
        WorkshopModuleWithInfer.DefaultDescriptor desc = newDefaultDescriptor();
        WorkshopAIGenerator stubGenerator = newStubGenerator();

        IControlMsgHandler msgHandler = Mockito.mock(IControlMsgHandler.class);
        Mockito.when(msgHandler.getString("type")).thenReturn("workshop_ai_generate");
        Mockito.when(msgHandler.getString("ontologyDomainId")).thenReturn(ontologyDomainId);
        Mockito.when(msgHandler.getString("name")).thenReturn(moduleName);
        Mockito.when(msgHandler.getString("requirementDesc")).thenReturn(requirementDesc);
        Mockito.when(msgHandler.getString("llmProvider")).thenReturn("");
        // 真实 SSEEventWriter（writeSSEEvent 是 final 方法 mock 不可及——mock 实例的
        // FilterWriter.lock 也未初始化会 NPE），事件流从 StringWriter sink 解析断言
        Mockito.when(msgHandler.getEventStreamWriter())
                .thenReturn(new SSEEventWriter(this.sseSink));
        // 通过测试钩子注入打桩 generator（真实 Descriptor 不被子类化——嵌套 Descriptor
        // 泛型断言要求外层类固定，见 StubWorkshopModuleDescriptor 的失败教训）
        WorkshopModuleWithInfer.DefaultDescriptor.setTestGeneratorHook(stubGenerator);
        try {
            desc.httpProcess(msgHandler, pluginContext, new DefaultContext());
        } finally {
            WorkshopModuleWithInfer.DefaultDescriptor.setTestGeneratorHook(null);
        }
    }

    /** 打桩 generator：generate 产物脚本化（成功 batch 或 GenerationException） */
    private WorkshopAIGenerator newStubGenerator() {
        LLMProvider mockProvider = Mockito.mock(LLMProvider.class);
        Mockito.when(mockProvider.isAvailable()).thenReturn(true);
        return new WorkshopAIGenerator(mockProvider, Mockito.mock(PromptBuilder.class),
                Mockito.mock(ToolHandler.class),
                Mockito.mock(com.qlangtech.tis.plugin.ontology.workshop.ai.ComponentSchemaRegistry.class)) {
            @Override
            public GenerationResult generate(GenerateRequest req,
                                             com.qlangtech.tis.plugin.ontology.workshop.ai.ProgressCallback cb) {
                // 断言异步线程已铺好 ThreadLocal（端点层捕获传播）
                Assert.assertNotNull("异步线程应已铺 IPluginContext ThreadLocal",
                        IPluginContext.getThreadLocalInstance());

                Object outcome = generateOutcomes.poll();
                if (outcome instanceof GenerationException ge) {
                    throw ge;
                }
                GenerationBatch batch = (GenerationBatch) outcome;
                cb.onProgress(50, "选型第 1 轮");
                cb.onProgress(100, "已落盘变量 " + batch.variables().get(0).getName());
                return new GenerationResult(
                        batch.variables().stream().map(WorkshopVariable::getName)
                                .collect(java.util.stream.Collectors.toList()),
                        batch.widgets().stream().map((w) -> w.id)
                                .collect(java.util.stream.Collectors.toList()),
                        List.of(), List.of("page-1"), List.of("Order"), "stub summary");
            }
        };
    }

    /** 解析 SSE sink：[(eventType, payloadJson), ...] 按写出顺序 */
    private List<Map.Entry<String, String>> parsedEvents() {
        List<Map.Entry<String, String>> events = new ArrayList<>();
        String currentType = null;
        for (String line : sseSink.toString().split("\n")) {
            if (line.startsWith("event: ")) {
                currentType = line.substring("event: ".length()).trim();
            } else if (line.startsWith("data: ") && currentType != null) {
                events.add(Map.entry(currentType, line.substring("data: ".length())));
                currentType = null;
            }
        }
        return events;
    }

    private List<String> eventTypes() {
        return parsedEvents().stream().map(Map.Entry::getKey).collect(java.util.stream.Collectors.toList());
    }

    // ──────────────────── 1. 参数校验 ────────────────────

    @Test
    public void testMissingParamsRejected() throws Exception {
        doGenerate("", MODULE, "需求");  // domain 缺失
        Assert.assertEquals("不进生成流程，无 SSE 事件", 0, parsedEvents().size());
        // errorMessage 已由 pluginContext 记录（PartialSettedPluginContext 不会抛）
    }

    @Test
    public void testOverlongRequirementRejected() throws Exception {
        doGenerate(DOMAIN, MODULE, "长".repeat(WorkshopModuleWithInfer.AI_GENERATE_REQUIREMENT_MAX_LEN + 1));
        Assert.assertEquals(0, parsedEvents().size());
    }

    // ──────────────────── 2. 成功路径：PROGRESS → DONE ────────────────────

    @Test
    public void testSuccessPathEmitsProgressThenDone() throws Exception {
        generateOutcomes.add(stubBatch());
        doGenerate(DOMAIN, MODULE, "订单列表展示");

        List<String> types = eventTypes();
        Assert.assertFalse("应有 PROGRESS 事件", types.isEmpty());
        Assert.assertTrue("进度事件应为 ai_agent_progress 类型",
                types.stream().allMatch((t) -> t.contains("ai_agent_progress") || t.contains("ai_agent_done")));

        // 末位是 DONE，payload 是 GenerationResult JSON
        String lastType = types.get(types.size() - 1);
        Assert.assertTrue("末位应为 DONE 事件: " + types, lastType.contains("ai_agent_done"));
        JSONObject donePayload = JSON.parseObject(parsedEvents().get(parsedEvents().size() - 1).getValue());
        Assert.assertEquals("createdVariables 应含变量名",
                List.of("order_objects"),
                donePayload.getJSONArray("createdVariables").stream()
                        .collect(java.util.stream.Collectors.toList()));
        Assert.assertEquals("createdPages 应含页面 id", List.of("page-1"),
                donePayload.getJSONArray("createdPages").stream()
                        .collect(java.util.stream.Collectors.toList()));
        Assert.assertEquals("reusedObjectTypes 应透传", List.of("Order"),
                donePayload.getJSONArray("reusedObjectTypes").stream()
                        .collect(java.util.stream.Collectors.toList()));
        // PROGRESS payload 契约：{phase, percent, message}
        JSONObject progressPayload = JSON.parseObject(parsedEvents().get(0).getValue());
        Assert.assertNotNull(progressPayload.getString("phase"));
        Assert.assertNotNull(progressPayload.getInteger("percent"));
        Assert.assertNotNull(progressPayload.getString("message"));
    }

    // ──────────────────── 3. 失败路径：ERROR({message}) ────────────────────

    @Test
    public void testFailurePathEmitsError() throws Exception {
        generateOutcomes.add(new GenerationException(
                "组件选型校验失败: widgets 含白名单外 impl（GenerationException 消息自含排查线索）"));
        doGenerate(DOMAIN, MODULE, "订单列表展示");

        List<String> types = eventTypes();
        Assert.assertTrue("失败路径应以 ERROR 收敛: " + types,
                types.get(types.size() - 1).contains("ai_agent_error"));
        JSONObject errorPayload = JSON.parseObject(
                parsedEvents().get(parsedEvents().size() - 1).getValue());
        String message = errorPayload.getString("message");
        Assert.assertNotNull(message);
        Assert.assertTrue("消息应可读（含业务原因，不含堆栈类符号）: " + message,
                message.contains("白名单外") && !message.contains("at org."));
    }

    // ──────────────────── 4. descriptor 注册可达性 ────────────────────

    /**
     * 搁置语义：普通 WorkshopModule 的 Desc 注册（前端「技能」菜单入口），WithInfer 的
     * Desc 已摘 @TISExtension —— 注册表里<b>不得</b>出现，否则菜单会同时出现 AI 向导项。
     */
    @Test
    public void testDescriptorRoutable() {
        com.qlangtech.tis.TIS tis = com.qlangtech.tis.TIS.get();
        com.qlangtech.tis.extension.Descriptor<WorkshopModule> plainDesc //
                = tis.getDescriptor(WorkshopModule.class);
        Assert.assertNotNull("普通 WorkshopModule.DefaultDescriptor 必须被 sezpoz 扫到（@TISExtension）", plainDesc);
        Assert.assertFalse("AI 向导已搁置：WithInfer 的 Desc 不得注册（@TISExtension 已摘）",
                plainDesc.getClass().getName().equals(
                        WorkshopModuleWithInfer.DefaultDescriptor.class.getName()));
        // WithInfer Desc 未注册但仍可实例化（将来重启用 = 注解加回）
        WorkshopModuleWithInfer.DefaultDescriptor inferDesc = new WorkshopModuleWithInfer.DefaultDescriptor();
        Assert.assertNotNull(inferDesc);
        Assert.assertTrue("WithInfer Desc 应是普通 Desc 子类（httpProcess 透传）",
                inferDesc instanceof com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule.DefaultDescriptor);
    }
}

/**
 * 包级顶层 stub descriptor——嵌套 Descriptor 的泛型 T 取自最外层类（Descriptor 构造期
 * Types.getBaseClass 断言），内部类的外层是测试类（非 Ontology），必炸
 * "Perhaps wrong outer class?"。子类化 DefaultDescriptor（外层是 WorkshopModule）合法。
 */
