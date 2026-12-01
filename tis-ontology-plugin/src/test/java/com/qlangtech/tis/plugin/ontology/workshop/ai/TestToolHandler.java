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
import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.aiagent.llm.LLMTool;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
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
 * step-11: ToolHandler 测试。
 *
 * <p>合法 impl 的 schema 生成依赖 TIS descriptor 扫描 + IPluginContext
 * 线程上下文（SELECTABLE 字段候选取数），守卫同 {@link TestComponentSchemaRegistry}：
 * 惰性列表在 try 内物化，不可达时整条 Assume 跳过。
 * 错误转文本类用例（未知 tool / 缺参数）不触达 registry，任何环境都真跑。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestToolHandler {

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

    @Before
    public void setUp() {
        if (!tisDescriptorReachable()) {
            return; // schema 生成类用例自行 Assume 跳过
        }
        PartialSettedPluginContext pluginContext = new PartialSettedPluginContext();
        DefaultContext turbieContext = new DefaultContext();
        // SELECTABLE 候选构建（WidgetOptionHelper）要求 domain / workshop extraParam 非空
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

    /**
     * 合法 widget impl → 返回 schema JSON 文本（parse 回 JSONObject，
     * {@code properties.impl} 含 const 约束）。注意 executeTool 序列化的是
     * {@code ITISJsonSchema.schema()}（内层对象），impl/vals 挂在
     * {@code properties} 下——与 TestComponentSchemaRegistry 解包
     * {@code root().schema.properties} 同一节点。
     */
    @Test
    public void testExecuteGetWidgetSchema() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ToolHandler handler = new ToolHandler(new ComponentSchemaRegistry());
        String result = handler.executeTool(ToolHandler.TOOL_GET_WIDGET_SCHEMA,
                "{\"impl\": \"" + OBJECT_TABLE_WIDGET + "\"}");

        JSONObject schemaProps = parseOrFail(result).getJSONObject("properties");
        Assert.assertNotNull("schema 应含 properties 定义", schemaProps);
        // schema 含 impl 属性约束（Describable 线格式：const 为该 FQCN）
        JSONObject implProp = schemaProps.getJSONObject("impl");
        Assert.assertNotNull("schema 应含 impl 属性约束", implProp);
        Assert.assertEquals(OBJECT_TABLE_WIDGET, implProp.getString("const"));
        // vals 结构存在（widget 配置字段的载体），含 ObjectTableWidget 关键绑定字段
        JSONObject valsProps = schemaProps.getJSONObject("vals").getJSONObject("properties");
        Assert.assertNotNull("vals 应含属性定义", valsProps);
        Assert.assertTrue("vals 应含 objectSetVar 绑定字段", valsProps.containsKey("objectSetVar"));
    }

    /**
     * 合法 variable impl → 返回 schema JSON 文本（parse 回 JSONObject，
     * {@code properties.impl} 含 const 约束）。
     */
    @Test
    public void testExecuteGetVariableSchema() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ToolHandler handler = new ToolHandler(new ComponentSchemaRegistry());
        String result = handler.executeTool(ToolHandler.TOOL_GET_VARIABLE_SCHEMA,
                "{\"impl\": \"" + OBJECT_SET_VARIABLE + "\"}");

        JSONObject schemaProps = parseOrFail(result).getJSONObject("properties");
        JSONObject implProp = schemaProps.getJSONObject("impl");
        Assert.assertNotNull("schema 应含 impl 属性约束", implProp);
        Assert.assertEquals(OBJECT_SET_VARIABLE, implProp.getString("const"));
    }

    /**
     * 未知 tool 名 → 返回 error JSON 不抛异常（错误文本回喂模型自行纠正）。
     */
    @Test
    public void testUnknownToolName() {
        ToolHandler handler = new ToolHandler(new ComponentSchemaRegistry());
        String result = handler.executeTool("get_nonexist_schema", "{\"impl\": \"foo.Bar\"}");
        assertErrorResult(result, "unknown tool");
    }

    /**
     * 缺 impl 参数 / arguments 为空 / 非 JSON → error JSON 不抛异常。
     */
    @Test
    public void testMissingOrMalformedArguments() {
        ToolHandler handler = new ToolHandler(new ComponentSchemaRegistry());

        // 缺 impl 参数
        assertErrorResult(handler.executeTool(ToolHandler.TOOL_GET_WIDGET_SCHEMA, "{}"), "impl");
        // arguments 空串（无参调用）
        assertErrorResult(handler.executeTool(ToolHandler.TOOL_GET_WIDGET_SCHEMA, ""), "impl");
        // arguments 非 JSON（错误消息指明参数不是合法 JSON）
        assertErrorResult(handler.executeTool( //
                ToolHandler.TOOL_GET_WIDGET_SCHEMA, "not-a-json"), "not valid json");
        // impl 为空串
        assertErrorResult(handler.executeTool( //
                ToolHandler.TOOL_GET_WIDGET_SCHEMA, "{\"impl\": \"  \"}"), "impl");
    }

    /**
     * impl 不存在 → registry 抛异常 → error JSON（消息含 impl 名），不抛出。
     */
    @Test
    public void testUnknownImpl() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ToolHandler handler = new ToolHandler(new ComponentSchemaRegistry());
        String unknown = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.NotExistWidget";
        String result = handler.executeTool(ToolHandler.TOOL_GET_WIDGET_SCHEMA,
                "{\"impl\": \"" + unknown + "\"}");
        assertErrorResult(result, "NotExistWidget");
    }

    /**
     * toolDefinitions() 与 prompt 工具段约定一致：名称、参数名（impl）、
     * OpenAI function calling 线格式。
     */
    @Test
    public void testToolDefinitionsConsistentWithPromptContract() {
        List<LLMTool> defs = ToolHandler.toolDefinitions();
        Assert.assertEquals(2, defs.size());

        for (LLMTool tool : defs) {
            Assert.assertTrue("工具名须与 prompt 工具段一致: " + tool.getName(),
                    tool.getName().equals(ToolHandler.TOOL_GET_WIDGET_SCHEMA) //
                            || tool.getName().equals(ToolHandler.TOOL_GET_VARIABLE_SCHEMA));
            Assert.assertTrue("description 不可为空（供模型判断何时调用）",
                    org.apache.commons.lang3.StringUtils.isNotEmpty(tool.getDescription()));

            JSONObject parameters = tool.getParameters();
            Assert.assertEquals("object", parameters.getString("type"));
            JSONObject properties = parameters.getJSONObject("properties");
            Assert.assertNotNull(properties);
            // 参数名统一为 impl（与 executeTool 解析键、prompt 约定逐字一致）
            JSONObject implProp = properties.getJSONObject(ToolHandler.ARG_IMPL);
            Assert.assertNotNull("参数名应为 impl", implProp);
            Assert.assertEquals("string", implProp.getString("type"));
            JSONArray required = parameters.getJSONArray("required");
            Assert.assertNotNull(required);
            Assert.assertEquals("required 应恰为 [impl]", 1, required.size());
            Assert.assertEquals(ToolHandler.ARG_IMPL, required.getString(0));

            // toJson() 是 OpenAI 请求体 tools 数组元素线格式
            JSONObject wire = tool.toJson();
            Assert.assertEquals("function", wire.getString("type"));
            JSONObject function = wire.getJSONObject("function");
            Assert.assertEquals(tool.getName(), function.getString("name"));
            Assert.assertEquals(parameters, function.getJSONObject("parameters"));
        }

        // 两 tool 名不重复（同一请求内须唯一）
        Assert.assertNotEquals(defs.get(0).getName(), defs.get(1).getName());
    }

    private static void assertErrorResult(String result, String msgContains) {
        JSONObject errorJson = parseOrFail(result);
        String error = errorJson.getString("error");
        Assert.assertNotNull("应含 error 键: " + result, error);
        Assert.assertTrue("error 消息应含关键信息[" + msgContains + "]: " + error,
                error.contains(msgContains));
    }

    private static JSONObject parseOrFail(String jsonText) {
        try {
            return JSON.parseObject(jsonText);
        } catch (Exception e) {
            throw new AssertionError("返回文本应为合法 JSON: " + jsonText, e);
        }
    }
}
