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
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyAction;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionMetadata;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameters;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionRuleSetter;
import com.qlangtech.tis.plugin.ontology.impl.action.DefaultOntologyAction;
import com.qlangtech.tis.plugin.ontology.impl.action.NoneCustomizeContent;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.CreateObjectRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.DeleteObjectRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.FromParameterValueSource;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.LiteralValueSource;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.ModifyObjectRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.PropertyMappingConfig;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ActionType;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ActionSpec;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GeneratedAction;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * step-16.5: Action 生成（混合模式）测试。
 *
 * <p>打桩方式：
 * <ul>
 *   <li>规则生成轮：Mockito stub 非 final 的 {@code chatJson 5 参}，脚本化 LLM 回答
 *       （扁平 {impl, vals} JSON），真实走 step-13 管线（FlatJsonToTisConverter →
 *       AttrValMap → createDescribable）还原 {@link ObjectActionType}；</li>
 *   <li>OT / 属性：Mockito mock {@link OntologyObjectType} / {@link OntologyProperty}
 *       （前置校验与参数池推导的抽象父类均可 mock，无需真实本体盘上状态）；</li>
 *   <li>落盘链：走真实磁盘（{@code OntologyDomain.getActionDir}），域 id 取独特值 +
 *       {@code @After} 整目录清理（{@link TestActionRuleSetterPersistence} 同款口径）。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestActionGeneration {

    /** 足够独特，避免碰到真实环境里的同名 domain / action（@After 整目录清理） */
    private static final String ONTOLOGY_DOMAIN_ID = "ai_action_gen_domain";
    private static final String ACTION_NAME = "create_order";
    private static final String OT_NAME = "Order";

    private static final String OBJECT_ACTION_TYPE //
            = "com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType";
    private static final String CREATE_RULE //
            = "com.qlangtech.tis.plugin.ontology.impl.action.rule.CreateObjectRule";

    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            DescriptorExtensionList<ActionType, Descriptor<ActionType>> list //
                    = tis == null ? null : tis.getDescriptorList(ActionType.class);
            return list != null && !list.isEmpty();
        } catch (Throwable t) {
            return false;
        }
    }

    @Before
    public void setUp() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());
        PartialSettedPluginContext pluginContext = new PartialSettedPluginContext();
        DefaultContext context = new DefaultContext();
        UploadPluginMeta.putPluginMeta(context, actionMeta().getDelegate());
        pluginContext.setContext(context);
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        IPluginContext.setPluginContext(null);
        // 落盘链走真实磁盘：测完整目录清理（TestActionRuleSetterPersistence 同款）
        FileUtils.deleteQuietly(com.qlangtech.tis.plugin.ontology.OntologyDomain.getActionDir(ONTOLOGY_DOMAIN_ID));
    }

    private static OntologyPluginMeta actionMeta() {
        return OntologyPluginMeta.create(Ontology.OntologyEnum.Action, ONTOLOGY_DOMAIN_ID)
                .setPluginIdVal(ACTION_NAME).setPersistence();
    }

    // ──────────────────── 打桩组件 ────────────────────

    private static OntologyProperty property(String name, boolean nullable, OntologyType type) {
        OntologyProperty col = Mockito.mock(OntologyProperty.class);
        Mockito.when(col.getName()).thenReturn(name);
        Mockito.when(col.isNullable()).thenReturn(nullable);
        Mockito.when(col.parseOntologyType()).thenReturn(type);
        try {
            com.qlangtech.tis.plugin.ontology.OntologyPropertyTypeRef typeRef //
                    = Mockito.mock(com.qlangtech.tis.plugin.ontology.OntologyPropertyTypeRef.class);
            Mockito.when(typeRef.getValueTypeRef()).thenReturn(Optional.empty());
            Mockito.when(col.getPropertyTypeRef()).thenReturn(typeRef);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return col;
    }

    /** mock OT：三个属性（含时间戳 createdAt）+ 已绑定数据源。属性须先建完再 stub（Mockito 提示 3：外层 when 未完成时不得嵌套创建/stubbing 另一 mock） */
    private static OntologyObjectType mockObjectType() {
        OntologyProperty col1 = property("order_id", false, OntologyType.STRING);
        OntologyProperty col2 = property("amount", true, OntologyType.DECIMAL);
        OntologyProperty col3 = property("createdAt", false, OntologyType.TIMESTAMP);
        com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeBinding binding //
                = Mockito.mock(com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeBinding.class);
        Mockito.when(binding.hasBound()).thenReturn(true);

        OntologyObjectType ot = Mockito.mock(OntologyObjectType.class);
        Mockito.when(ot.getCols()).thenReturn(List.of(col1, col2, col3));
        Mockito.when(ot.getDataSourceBinding()).thenReturn(binding);
        return ot;
    }

    /**
     * 规则生成轮的 LLM 回答：CREATE 规则 + 三态 source 各一行
     * （FromParam / Literal / CurrentTime），线格式同 LLM 输出（扁平 + $id 判别）。
     */
    private static String ruleJson(String mappingTarget, String sourceKind) {
        String sourceJson;
        switch (sourceKind) {
            case "param":
                sourceJson = "{\"$id\": \"" + FROM_PARAM_SOURCE() + "\", \"parameterRef\": \"order_id\"}";
                break;
            case "literal":
                sourceJson = "{\"$id\": \"" + LITERAL_SOURCE() + "\", \"literalValue\": \"N/A\"}";
                break;
            default:
                sourceJson = "{\"$id\": \"" + CURRENT_TIME_SOURCE() + "\"}";
        }
        return """
                {"impl": "%s", "vals": {
                  "ruleName": "%s",
                  "objectTypeReference": "%s",
                  "objectRule": {"$id": "%s", "propertyMappings": [
                     {"target": "%s", "source": %s} ] } } }"""
                .formatted(OBJECT_ACTION_TYPE, ACTION_NAME, OT_NAME, CREATE_RULE, mappingTarget, sourceJson);
    }

    private static String FROM_PARAM_SOURCE() {
        return "com.qlangtech.tis.plugin.ontology.impl.action.rule.FromParameterValueSource";
    }

    private static String LITERAL_SOURCE() {
        return "com.qlangtech.tis.plugin.ontology.impl.action.rule.LiteralValueSource";
    }

    private static String CURRENT_TIME_SOURCE() {
        return "com.qlangtech.tis.plugin.ontology.impl.action.rule.CurrentTimeValueSource";
    }

    /** Mockito stub chatJson（脚本队列 + 捕获 prompt）——TestGenerationLoop 同款 */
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

    // ──────────────────── 1. 前置校验（fail fast） ────────────────────

    @Test
    public void testPrecheckOtNotExist() {
        ActionInstanceBuilder builder = new ActionInstanceBuilder(
                Mockito.mock(LLMProvider.class), new ComponentSchemaRegistry());
        try {
            builder.build(new ActionSpec(ACTION_NAME, "创建订单", "NotExistObjectType",
                            ActionSpec.RuleType.CREATE),
                    ONTOLOGY_DOMAIN_ID, List.of(), List.of());
            Assert.fail("OT 不存在应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("错误应含 OT 名与指引: " + e.getMessage(),
                    e.getMessage().contains("NotExistObjectType") && e.getMessage().contains("不存在"));
        }
    }

    @Test
    public void testPrecheckDuplicateActionName() {
        ActionInstanceBuilder builder = new ActionInstanceBuilder(
                Mockito.mock(LLMProvider.class), new ComponentSchemaRegistry());
        try {
            // 存量重名（loadObjectTypeDetail 在重名检查之后，此处不会触达——域里无该 OT 时
            // 先撞重名抛错，正是本用例要钉的「程序化层失败直接抛、不进 LLM 轮」）
            builder.build(new ActionSpec(ACTION_NAME, "创建订单", OT_NAME, ActionSpec.RuleType.CREATE),
                    ONTOLOGY_DOMAIN_ID, List.of(ACTION_NAME), List.of());
            Assert.fail("与存量 Action 重名应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("错误应指明重名: " + e.getMessage(), e.getMessage().contains("重名"));
        }
    }

    // ──────────────────── 2. 规则生成轮（LLM → ObjectActionType） ────────────────────

    @Test
    public void testRuleGenerationAndParamsDerivation() {
        // OT 前置校验走真实 Ontology.loadObjectTypeDetail——本环境无该 OT，
        // 用 Mockito mock 静态方法不可行（无 mockito-inline），改为：
        // build() 全链路走「真实 precheck」，这里用 TestActionRuleSetterPersistence 的
        // 真实盘上 seed 思路无法造 OT…… 故本用例直接验证「generateRule 之后的组装段」：
        // 通过 mock OT 手工调 deriveParams + 组装 + 落盘链（generateRule 由 JSON 直建）。
        ActionInstanceBuilder builder = builder();

        OntologyObjectType ot = mockObjectType();
        // 反射调 package 私有 deriveParams（同包测试可直接调）
        ActionParameters params = builder.deriveParams(ONTOLOGY_DOMAIN_ID, ot);

        // 参数池断言：数量 = OT 属性数；required = !nullable；parameterId 无保留字
        Assert.assertEquals(3, params.parameters.size());
        Map<String, Boolean> requiredByName = new java.util.LinkedHashMap<>();
        for (com.qlangtech.tis.plugin.ontology.impl.action.ActionParameterConfig p : params.parameters) {
            requiredByName.put(p.parameterId, p.required());
            if (p.dataType instanceof com.qlangtech.tis.plugin.ontology.impl.action.PrimitiveDataType primitive) {
                Assert.assertNotNull("widgetType 程序化解析不得为空: " + p.parameterId, primitive.widgetType);
            } else {
                Assert.fail("ActionParameterMapper.create 应产 PrimitiveDataType: " + p.parameterId);
            }
        }
        Assert.assertEquals(Map.of("order_id", true, "amount", false, "createdAt", true),
                requiredByName);
        // 固定默认
        Assert.assertTrue("submitButton 应为 NoneCustomizeContent",
                params.submitButton instanceof NoneCustomizeContent);
        Assert.assertTrue("successMessage 应为 NoneCustomizeContent",
                params.successMessage instanceof NoneCustomizeContent);
        Assert.assertNotNull(params.displayConfig);
    }

    @Test
    public void testRuleInstanceBuildsFromLlmJson() {
        // generateRule 需要真实 OT precheck，无法在无盘环境走通；此处钉「LLM JSON →
        // ObjectActionType 实例」的还原段（step-13 管线）+ 修复环校验逻辑：
        PluginInstanceBuilder instanceBuilder = new PluginInstanceBuilder();
        ObjectActionType rule = instanceBuilder.build(
                (JSONObject) JSONObject.parse(ruleJson("order_id", "param")), ObjectActionType.class);

        Assert.assertEquals(ACTION_NAME, rule.ruleName);
        Assert.assertEquals(OT_NAME, rule.objectTypeReference);
        Assert.assertTrue("objectRule 应还原为 CreateObjectRule", rule.objectRule instanceof CreateObjectRule);
        CreateObjectRule createRule = (CreateObjectRule) rule.objectRule;
        Assert.assertNotNull(createRule.propertyMappings);
        Assert.assertEquals(1, createRule.propertyMappings.size());
        PropertyMappingConfig mapping = createRule.propertyMappings.get(0);
        Assert.assertEquals("order_id", mapping.target);
        Assert.assertTrue("source 应还原为 FromParameterValueSource",
                mapping.source instanceof FromParameterValueSource);
        Assert.assertEquals("order_id", ((FromParameterValueSource) mapping.source).parameterRef);

        // validateRule（包私有，同包直调）：合法映射行零错误
        java.util.Set<String> otProps = java.util.Set.of("order_id", "amount", "createdAt");
        Assert.assertTrue("合法映射行应零错误", ActionInstanceBuilder.validateRule(rule,
                new ActionSpec(ACTION_NAME, "创建订单", OT_NAME, ActionSpec.RuleType.CREATE),
                otProps, java.util.Set.of("order_id", "amount", "createdAt")).isEmpty());

        // 悬空 target 报一条
        ObjectActionType badRule = instanceBuilder.build(
                (JSONObject) JSONObject.parse(ruleJson("ghost_prop", "param")), ObjectActionType.class);
        List<String> errs = ActionInstanceBuilder.validateRule(badRule,
                new ActionSpec(ACTION_NAME, "创建订单", OT_NAME, ActionSpec.RuleType.CREATE),
                otProps, java.util.Set.of("order_id"));
        Assert.assertEquals(1, errs.size());
        Assert.assertTrue("应报 target 不在属性清单: " + errs.get(0), errs.get(0).contains("ghost_prop"));

        // ruleType 与 objectRule 不匹配报一条
        List<String> mismatch = ActionInstanceBuilder.validateRule(rule,
                new ActionSpec(ACTION_NAME, "创建订单", OT_NAME, ActionSpec.RuleType.DELETE),
                otProps, java.util.Set.of("order_id"));
        Assert.assertEquals(1, mismatch.size());
        Assert.assertTrue("应报规则类型不匹配: " + mismatch.get(0), mismatch.get(0).contains("DeleteObjectRule"));
    }

    // ──────────────────── 3. 组装 + 三文件落盘链（真实磁盘） + round-trip ────────────────────

    @Test
    public void testPersistThreeFilesAndRoundTrip() throws Exception {
        // 组装：规则（LLM JSON 直建）+ 参数池（mock OT 推导）→ 宿主
        PluginInstanceBuilder instanceBuilder = new PluginInstanceBuilder();
        ObjectActionType rule = instanceBuilder.build(
                (JSONObject) JSONObject.parse(ruleJson("order_id", "param")), ObjectActionType.class);
        rule.ruleName = ACTION_NAME;

        ActionInstanceBuilder builder = builder();
        ActionParameters params = builder.deriveParams(ONTOLOGY_DOMAIN_ID, mockObjectType());

        ActionMetadata metadata = new ActionMetadata();
        metadata.name = ACTION_NAME;
        metadata.displayName = "创建订单";
        metadata.description = "AI 生成的创建订单 Action";
        ActionRuleSetter ruleSetter = new ActionRuleSetter();
        List<ActionType> rules = new ArrayList<>();
        rules.add(rule);
        ruleSetter.actionTypes = rules;
        DefaultOntologyAction host = new DefaultOntologyAction();
        host.setSteps(new OneStepOfMultiSteps[]{metadata, ruleSetter});

        GeneratedAction generated = new GeneratedAction(host, params, rule);
        PartialSettedPluginContext pluginContext = (PartialSettedPluginContext) IPluginContext.getThreadLocalInstance();

        // ══ 三文件落盘链 ══
        ActionPersistence.persist(ONTOLOGY_DOMAIN_ID, generated, pluginContext);

        File actionDir = com.qlangtech.tis.plugin.ontology.OntologyDomain.getActionDir(ONTOLOGY_DOMAIN_ID);
        // ① 宿主 XML
        File hostXml = new File(actionDir, Descriptor.getPluginFileName(ACTION_NAME));
        Assert.assertTrue("宿主 XML 应存在: " + hostXml, hostXml.exists());
        // ② form 产物
        File formGroovy = new File(new File(actionDir,
                com.qlangtech.tis.plugin.ontology.impl.action.ActionFormDescriptorBuilder.KEY_FORM_SUB_DIR), ACTION_NAME + ".groovy");
        Assert.assertTrue("form groovy 应存在: " + formGroovy, formGroovy.exists());
        Assert.assertTrue("form json 应存在", new File(formGroovy.getParentFile(), ACTION_NAME + ".json").exists());
        // ③ params XML
        File paramsXml = new File(new File(actionDir, "params"), Descriptor.getPluginFileName(ACTION_NAME));
        Assert.assertTrue("params XML 应存在: " + paramsXml, paramsXml.exists());

        // ══ round-trip：宿主 + 参数池从磁盘读回 ══
        OntologyAction reloadedHost = ActionPersistence.loadHost(ONTOLOGY_DOMAIN_ID, ACTION_NAME);
        Assert.assertTrue("读回应为 DefaultOntologyAction", reloadedHost instanceof DefaultOntologyAction);
        DefaultOntologyAction host2 = (DefaultOntologyAction) reloadedHost;
        Assert.assertEquals("Metadata 步骤应还原", ACTION_NAME, host2.getName());
        OneStepOfMultiSteps[] steps = host2.getMultiStepsSavedItems();
        Assert.assertEquals("两步骤", 2, steps.length);
        Assert.assertTrue("第二步应为 ActionRuleSetter", steps[1] instanceof ActionRuleSetter);
        Assert.assertEquals("规则应还原为 ObjectActionType 且名一致", ACTION_NAME,
                ((ObjectActionType) ((ActionRuleSetter) steps[1]).actionTypes.get(0)).ruleName);

        ActionParameters reloadedParams = ActionPersistence.loadParams(ONTOLOGY_DOMAIN_ID, ACTION_NAME);
        Assert.assertEquals("参数池 round-trip 数量一致", params.parameters.size(),
                reloadedParams.parameters.size());
        Assert.assertEquals("参数名一致", "order_id", reloadedParams.parameters.get(0).parameterId);
        Assert.assertTrue("submitButton round-trip 保持 None",
                reloadedParams.submitButton instanceof NoneCustomizeContent);

        // ══ form loadFromDisk 可编译还原 ══
        com.qlangtech.tis.util.DescriptorsMeta formMeta //
                = com.qlangtech.tis.plugin.ontology.impl.action.ActionFormDescriptorBuilder
                .loadFromDisk(ONTOLOGY_DOMAIN_ID, ACTION_NAME);
        Assert.assertNotNull("loadFromDisk 应成功编译还原 form descriptor", formMeta);
    }

    // ──────────────────── 4. 补偿：② 失败 → ① 回滚 ────────────────────

    @Test
    public void testCompensationOnFormFailure() {
        // 组装一个 host（可写）+ params（让 writeToDisk 失败：parameterId 为 null 的参数行）
        PluginInstanceBuilder instanceBuilder = new PluginInstanceBuilder();
        ObjectActionType rule = instanceBuilder.build(
                (JSONObject) JSONObject.parse(ruleJson("order_id", "param")), ObjectActionType.class);
        rule.ruleName = ACTION_NAME;

        ActionMetadata metadata = new ActionMetadata();
        metadata.name = ACTION_NAME;
        metadata.displayName = "创建订单";
        metadata.description = "补偿测试";
        ActionRuleSetter ruleSetter = new ActionRuleSetter();
        List<ActionType> rules = new ArrayList<>();
        rules.add(rule);
        ruleSetter.actionTypes = rules;
        DefaultOntologyAction host = new DefaultOntologyAction();
        host.setSteps(new OneStepOfMultiSteps[]{metadata, ruleSetter});

        ActionParameters badParams = new ActionParameters();
        // parameters 为 null → buildUncached 推导扁平表单时 NPE → ② 抛 → ① 被回滚
        badParams.submitButton = new NoneCustomizeContent();
        badParams.successMessage = new NoneCustomizeContent();

        GeneratedAction generated = new GeneratedAction(host, badParams, rule);
        PartialSettedPluginContext pluginContext = (PartialSettedPluginContext) IPluginContext.getThreadLocalInstance();

        try {
            ActionPersistence.persist(ONTOLOGY_DOMAIN_ID, generated, pluginContext);
            Assert.fail("② 失败应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("异常应说明已回滚: " + e.getMessage(), e.getMessage().contains("回滚"));
        }
        // ① 已被清理：宿主 XML 不存在
        File actionDir = com.qlangtech.tis.plugin.ontology.OntologyDomain.getActionDir(ONTOLOGY_DOMAIN_ID);
        File hostXml = new File(actionDir, Descriptor.getPluginFileName(ACTION_NAME));
        Assert.assertFalse("② 失败后宿主 XML 应被补偿删除", hostXml.exists());
    }

    // ──────────────────── helpers ────────────────────

    private static ActionInstanceBuilder builder() {
        return new ActionInstanceBuilder(Mockito.mock(LLMProvider.class), new ComponentSchemaRegistry());
    }
}
