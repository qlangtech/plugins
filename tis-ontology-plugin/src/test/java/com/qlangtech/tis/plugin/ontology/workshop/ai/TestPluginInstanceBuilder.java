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
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.NoPagenator;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WidgetColumnConfig;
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

import java.util.List;
import java.util.Objects;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;

/**
 * step-13: PluginInstanceBuilder round-trip 测试。
 *
 * <p>不用 LLM：手工构造符合组件 schema 的<b>扁平</b> JSON（LLM 输出形态），
 * 走完整转换链（FlatJsonToTisConverter → AttrValMap.parseDescribableMap →
 * createDescribable）→ 逐字段断言实例值。样本 JSON 存 test resources
 * （sample/ 包），供 step-16 生成轮测试复用。
 *
 * <p>覆盖三个关键线格式：
 * <ol>
 *   <li>type-13（columns，MULTI_DESCRIBLE_PLUGIN）：扁平数组 → descVal.vals 行键表</li>
 *   <li>单多态（pagenator / definitionConfig）：{id, ...} → descVal 包装</li>
 *   <li>叶子字段：_primaryVal 包装</li>
 * </ol>
 *
 * <p>schema 生成 / descriptor 扫描依赖 TIS 运行期 + IPluginContext 线程上下文
 * （ValueChangePipe 序列化硬依赖线程上下文，见 FlatJsonToTisConverter 内部
 * applicableDescriptors 等取数），守卫同 {@link TestComponentSchemaRegistry}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestPluginInstanceBuilder {

    private static final String AI_TEST_DOMAIN = "ai_test_domain";
    private static final String AI_TEST_MODULE = "ai_test_module";

    private static final String OBJECT_TABLE_WIDGET //
            = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget";
    private static final String OBJECT_SET_VARIABLE //
            = "com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable";

    /** descriptor 扫描是否可用（惰性物化在 try 内，异常漏成跳过而非失败） */
    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            return tis != null //
                    && !Objects.requireNonNull(tis.getDescriptorList(IWorkshopWidget.class)).isEmpty() //
                    && TIS.get().getDescriptor(OBJECT_TABLE_WIDGET) != null;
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
        // SELECTABLE / applicableDescriptors 的候选构建要求 domain / workshop extraParam 非空
        UploadPluginMeta.putPluginMeta(turbieContext, UploadPluginMeta.parse("widget:require,"
                + NAME_ONTOLOGY_DOMAIN + "_" + AI_TEST_DOMAIN
                + "," + KEY_WORKSHOP + "_" + AI_TEST_MODULE));
        pluginContext.setContext(turbieContext);
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        // thread-local 不清会污染同 JVM 的其他测试（surefire 默认复用 fork）
        IPluginContext.setPluginContext(null);
    }

    private static JSONObject loadSample(String fileName) {
        return JsonUtil.loadJSON(TestPluginInstanceBuilder.class, fileName);
    }

    /**
     * 关键 round-trip：ObjectTableWidget（含 type-13 columns 扁平数组 + 单多态 pagenator）
     * → 实例逐字段断言。
     */
    @Test
    public void testWidgetRoundTrip() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        JSONObject sample = loadSample("sample/object-table-widget.flat.json");
        Assert.assertEquals(OBJECT_TABLE_WIDGET, sample.getString("impl"));

        ObjectTableWidget widget = new PluginInstanceBuilder().build(sample, ObjectTableWidget.class);

        Assert.assertEquals("order_table", widget.id);
        Assert.assertEquals("订单列表", widget.title);
        // SELECTABLE 叶子字段
        Assert.assertEquals("order_objects", widget.objectSetVar);
        // 单多态字段：{id: FQCN} → NoPagenator 实例
        Assert.assertNotNull("pagenator 必须被解析成实例", widget.pagenator);
        Assert.assertEquals(NoPagenator.class, widget.pagenator.getClass());
        // type-13 字段：扁平数组 → List<WidgetColumnConfig>
        Assert.assertNotNull("columns 必须被解析出来", widget.columns);
        Assert.assertEquals(2, widget.columns.size());

        WidgetColumnConfig col0 = widget.columns.get(0);
        Assert.assertEquals("order_id", col0.prop);
        Assert.assertEquals("订单ID", col0.label);
        Assert.assertEquals(Integer.valueOf(160), col0.width);
        Assert.assertEquals("prop 是 identity 字段", "order_id", col0.identityValue());

        WidgetColumnConfig col1 = widget.columns.get(1);
        Assert.assertEquals("amount", col1.prop);
        Assert.assertEquals("金额", col1.label);
        Assert.assertEquals(Integer.valueOf(120), col1.width);
    }

    /**
     * ObjectSetVariable round-trip：definitionConfig 嵌套多态（ObjectSetDefinitionConfig
     * + objectType）必须一并解析。
     */
    @Test
    public void testVariableRoundTrip() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        JSONObject sample = loadSample("sample/object-set-variable.flat.json");
        Assert.assertEquals(OBJECT_SET_VARIABLE, sample.getString("impl"));

        ObjectSetVariable variable = new PluginInstanceBuilder().build(sample, ObjectSetVariable.class);

        Assert.assertEquals("order_objects", variable.name);
        Assert.assertNotNull("definitionConfig 必须被解析成实例", variable.definitionConfig);
        Assert.assertEquals(ObjectSetDefinitionConfig.class, variable.definitionConfig.getClass());
        ObjectSetDefinitionConfig defCfg = (ObjectSetDefinitionConfig) variable.definitionConfig;
        Assert.assertEquals("Order", defCfg.objectType);
        // filters 未提供 → 走字段初始化器（空清单），不得为 null
        Assert.assertNotNull(defCfg.filters);
        Assert.assertTrue(defCfg.filters.isEmpty());
    }

    /**
     * build(String) 入口：markdown 代码块包裹的 LLM 回答必须被容错解析。
     */
    @Test
    public void testMarkdownWrappedBuild() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        String llmOutput = "```json\n" + loadSample("sample/object-set-variable.flat.json").toJSONString() + "\n```";
        ObjectSetVariable variable = new PluginInstanceBuilder().build(llmOutput, ObjectSetVariable.class);
        Assert.assertEquals("order_objects", variable.name);
    }

    /**
     * 类型断言：产出实例与期望类型不符时明确抛错（防模型选错 impl 静默返回异类实例）。
     */
    @Test
    public void testTypeMismatch() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        try {
            new PluginInstanceBuilder().build(loadSample("sample/object-table-widget.flat.json"),
                    ObjectSetVariable.class);
            Assert.fail("期望类型不符应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("异常消息应含期望类型: " + e.getMessage(),
                    e.getMessage().contains(ObjectSetVariable.class.getName()));
            Assert.assertTrue("异常消息应含实际类型: " + e.getMessage(),
                    e.getMessage().contains(ObjectTableWidget.class.getName()));
        }
    }

    /**
     * 畸形输入：缺 impl → 转换链明确抛错，不静默。
     */
    @Test
    public void testMissingImpl() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        JSONObject noImpl = new JSONObject();
        noImpl.put("vals", new JSONObject());
        try {
            new PluginInstanceBuilder().build(noImpl, ObjectTableWidget.class);
            Assert.fail("缺 impl 应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("异常消息应指明缺 impl: " + e.getMessage(),
                    e.getMessage().contains("impl"));
        }
    }

    /**
     * vals 形态错：type-13 字段（columns）给了非数组值 → 新增的
     * convertMultiDescribleField 分支明确抛错，不静默。
     */
    @Test
    public void testType13FieldShapeError() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        JSONObject badShape = new JSONObject();
        badShape.put("impl", OBJECT_TABLE_WIDGET);
        JSONObject vals = new JSONObject();
        vals.put("columns", "not-an-array");
        badShape.put("vals", vals);
        try {
            new PluginInstanceBuilder().build(badShape, ObjectTableWidget.class);
            Assert.fail("type-13 字段非数组应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("异常消息应指明 columns 字段与 MULTI_DESCRIBLE_PLUGIN: " + e.getMessage(),
                    e.getMessage().contains("columns")
                            && e.getMessage().contains("MULTI_DESCRIBLE_PLUGIN"));
        }
    }

    /**
     * 生成轮 prompt 构造（静态方法，不依赖 collector）：单实例 prompt 必须携带
     * impl FQCN / 绑定变量清单 / 复用 OT 清单 / 已有 identity 清单；Variable
     * 同构校验一并进行。
     */
    @Test
    public void testBuildInstancePrompt() {
        WidgetProfile widgetProfile = new WidgetProfile(OBJECT_TABLE_WIDGET, "Object Table",
                "core-display", "以表格形式展示对象列表");
        String widgetPrompt = PromptBuilder.buildWidgetInstancePrompt(widgetProfile, "订单报表",
                List.of("order_objects"), List.of("Order"), List.of("create_order"),
                List.of("order_widgets"));
        Assert.assertTrue("应含目标 impl FQCN: " + widgetPrompt, widgetPrompt.contains(OBJECT_TABLE_WIDGET));
        Assert.assertTrue("应含需求背景", widgetPrompt.contains("订单报表"));
        Assert.assertTrue("应含组件说明", widgetPrompt.contains("以表格形式展示对象列表"));
        Assert.assertTrue("应含可绑定变量清单", widgetPrompt.contains("order_objects"));
        Assert.assertTrue("应含复用 OT 清单", widgetPrompt.contains("Order"));
        Assert.assertTrue("应含 Action 名池（v3.1）", widgetPrompt.contains("create_order"));
        Assert.assertTrue("应含已有 identity 清单（防重名）", widgetPrompt.contains("order_widgets"));
        Assert.assertTrue("应约束只输出 JSON", widgetPrompt.contains("只输出一个 JSON 对象"));

        VariableProfile variableProfile = new VariableProfile(OBJECT_SET_VARIABLE,
                VariableType.OBJECT_SET, "对象集合变量", "对象集合类型参数");
        String variablePrompt = PromptBuilder.buildVariableInstancePrompt(variableProfile, "订单报表",
                List.of("Order"), List.of("order_objects"));
        Assert.assertTrue("应含目标 impl FQCN: " + variablePrompt, variablePrompt.contains(OBJECT_SET_VARIABLE));
        Assert.assertTrue("应含变量类型", variablePrompt.contains(VariableType.OBJECT_SET.name()));
        Assert.assertTrue("应含复用 OT 清单", variablePrompt.contains("Order"));
        Assert.assertTrue("应含已有 identity 清单", variablePrompt.contains("order_objects"));
    }
}
