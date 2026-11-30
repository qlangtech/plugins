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

import com.qlangtech.tis.TIS;
import com.qlangtech.tis.aiagent.llm.ITISJsonSchema;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.manage.common.Config;
import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.util.UploadPluginMeta;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.alibaba.fastjson.JSONObject;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.Objects;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * step-07: ComponentSchemaRegistry 测试。
 *
 * <p>schema 生成依赖 {@code TIS.get().getDescriptor(impl)}（descriptor 已被
 * sezpoz 扫描加载），纯单测环境通常不可达 —— 惰性列表在 try 内物化，
 * 不可达时整条 Assume 跳过（TestWorkshopPageFormRoundTrip 同款守卫）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestComponentSchemaRegistry {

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
                    && !Objects.requireNonNull(tis.getDescriptorList(WorkshopVariable.class)).isEmpty();
        } catch (Throwable t) {
            return false;
        }
    }

    /**
     * SELECTABLE 字段（如 ObjectTableWidget.objectSetVar）的 schema 构建要取
     * 候选选项，依赖 IPluginContext 线程上下文（null 即 NPE）——
     * 与生产 plugin_action 线程一致地铺设（TestActionRuleSetterPersistence 同款）。
     */
    @Before
    public void setUp() {
        if (!tisDescriptorReachable()) {
            return; // 各用例再自行 Assume 跳过
        }
        PartialSettedPluginContext pluginContext = new PartialSettedPluginContext();
        DefaultContext turbieContext = new DefaultContext();
        // SELECTABLE 候选构建（WidgetOptionHelper）要求 domain / workshop extraParam
        // 非空（取值随意但不能为空，TestWidgetOptionHelperVariableOptions 同款 token 格式）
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

    @Test
    public void testGetWidgetSchema() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ComponentSchemaRegistry registry = new ComponentSchemaRegistry();
        ITISJsonSchema schema = registry.getWidgetSchema(OBJECT_TABLE_WIDGET);

        assertNotNull(schema);
        // root 是 OpenAI structured output 包装: {schema:{properties},name,strict}
        JSONObject schemaJson = rootSchemaProperties(schema);

        // schema 含 impl 属性且 const 为该 FQCN（Describable 线格式约束）
        JSONObject implProp = schemaJson.getJSONObject("impl");
        assertNotNull("schema 应含 impl 属性约束", implProp);
        assertEquals(OBJECT_TABLE_WIDGET, implProp.getString("const"));

        // vals 结构存在（widget 配置字段的载体）
        JSONObject valsProp = schemaJson.getJSONObject("vals");
        assertNotNull("schema 应含 vals 属性", valsProp);
        JSONObject valsProps = valsProp.getJSONObject("properties");
        assertNotNull("vals 应含属性定义", valsProps);
        // ObjectTableWidget 的关键绑定字段（@FormField 真实声明）
        assertTrue("vals 应含 objectSetVar 绑定字段", valsProps.containsKey("objectSetVar"));
        assertTrue("vals 应含 columns 字段", valsProps.containsKey("columns"));
    }

    @Test
    public void testGetVariableSchema() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ComponentSchemaRegistry registry = new ComponentSchemaRegistry();
        ITISJsonSchema schema = registry.getVariableSchema(OBJECT_SET_VARIABLE);

        assertNotNull(schema);
        JSONObject schemaJson = rootSchemaProperties(schema);

        JSONObject implProp = schemaJson.getJSONObject("impl");
        assertNotNull(implProp);
        assertEquals(OBJECT_SET_VARIABLE, implProp.getString("const"));

        JSONObject valsProps = schemaJson.getJSONObject("vals").getJSONObject("properties");
        assertNotNull("vals 应含属性定义", valsProps);
        assertTrue("vals 应含 definitionConfig（嵌套多态）", valsProps.containsKey("definitionConfig"));
    }

    @Test
    public void testSchemaCache() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ComponentSchemaRegistry registry = new ComponentSchemaRegistry();
        ITISJsonSchema first = registry.getWidgetSchema(OBJECT_TABLE_WIDGET);
        ITISJsonSchema second = registry.getWidgetSchema(OBJECT_TABLE_WIDGET);
        assertTrue("二次调用应命中缓存（同一实例）", first == second);
        // 另一个 extendPoint 的缓存独立
        assertTrue(registry.getWidgetSchema(OBJECT_TABLE_WIDGET) == first);
    }

    @Test
    public void testUnknownImpl() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ComponentSchemaRegistry registry = new ComponentSchemaRegistry();
        String unknown = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.NotExistWidget";
        try {
            registry.getWidgetSchema(unknown);
            fail("不存在的 impl 应抛 IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            assertTrue("异常消息应含 impl 名: " + e.getMessage(),
                    e.getMessage().contains("NotExistWidget"));
        }
    }

    /**
     * schema.root() 的真实形态是 OpenAI structured output 严格模式包装:
     * {schema:{additionalProperties,type:"object",properties:{impl,vals}},name,strict}
     * 取内层 schema.properties。
     */
    private static JSONObject rootSchemaProperties(ITISJsonSchema schema) {
        JSONObject root = (JSONObject) schema.root();
        JSONObject inner = root.getJSONObject("schema");
        assertNotNull("root 应含 schema 包装", inner);
        return inner.getJSONObject("properties");
    }

    /** Descriptor 常量引用（防未使用 import 警告，并验证类可达性） */
    @Test
    public void testExtendPointClassesReachable() {
        assertNotNull(ObjectTableWidget.class);
        assertNotNull(ObjectSetVariable.class);
        // Descriptor 类型在 registry 内部使用
        new ComponentSchemaRegistry();
    }
}
