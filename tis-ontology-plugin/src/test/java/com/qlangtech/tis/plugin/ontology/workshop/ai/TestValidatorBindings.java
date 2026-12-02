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
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.plugin.ontology.workshop.ai.ConfigValidator.WidgetBinding;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.ChartLayer;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.BooleanVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ChartXYWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.FilterListWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectListWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.TimelineWidget;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * step-15: ConfigValidator 引用完整性 + 类型匹配测试。
 *
 * <p>规则表字段名的机器化核对（验收标准「字段名 100% 对照真实 @FormField」）：
 * {@link #testRuleTableFieldsExistOnRealClasses} 对 {@link ConfigValidator#BINDING_RULES}
 * 逐条反射断言字段真实存在（简单字段直接取；嵌套路径逐段核对，中段必须是 List）。
 *
 * <p>validateDefinitionConfigs 需要 TIS descriptor 运行期（getDescriptor 走 sezpoz 扫描），
 * 守卫同 {@link TestComponentSchemaRegistry}；纯绑定校验用例不依赖 TIS，任何环境真跑。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestValidatorBindings {

    private static final ConfigValidator VALIDATOR = new ConfigValidator();

    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            return tis != null //
                    && TIS.get().getDescriptor(ObjectSetDefinitionConfig.class) != null;
        } catch (Throwable t) {
            return false;
        }
    }

    // ===================================================================
    //  规则表机器化核对（验收标准：字段名 100% 对照真实 @FormField）
    // ===================================================================

    @Test
    public void testRuleTableFieldsExistOnRealClasses() throws Exception {
        Assert.assertEquals("规则表应覆盖 11 条核对过的绑定"
                + "（Timeline 多图层改造后数据源与选中写回拆成两条）",
          11, ConfigValidator.BINDING_RULES.size());

        for (ConfigValidator.BindingRule rule : ConfigValidator.BINDING_RULES) {
            String path = rule.fieldPath();
            int nestIdx = path.indexOf("[].");
            if (nestIdx < 0) {
                // 简单字段：宿主类上必须存在 public String 字段（SELECTABLE 约定）
                Assert.assertTrue("规则表字段须为 public: " + rule.hostImpl().getSimpleName() + "." + path,
                        java.lang.reflect.Modifier.isPublic(
                                rule.hostImpl().getField(path).getModifiers()));
                Assert.assertEquals("绑定字段须为 String 类型: " + path,
                        String.class, rule.hostImpl().getField(path).getType());
            } else {
                // 嵌套路径：中段是宿主上的 public List 字段；末段是泛型元素类上的 public String 字段
                String listField = path.substring(0, nestIdx);
                String leafField = path.substring(nestIdx + 3);
                java.lang.reflect.Field listFieldDecl = rule.hostImpl().getField(listField);
                Assert.assertTrue("中间段须为 List: " + path,
                        List.class.isAssignableFrom(listFieldDecl.getType()));
                if (listFieldDecl.getGenericType() instanceof java.lang.reflect.ParameterizedType pt) {
                    Class<?> elementClazz = (Class<?>) pt.getActualTypeArguments()[0];
                    Assert.assertEquals("嵌套元素字段须为 public String: " + path,
                            String.class, elementClazz.getField(leafField).getType());
                }
            }
            Assert.assertFalse("每条规则的期望类型不可为空: " + path, rule.expectedTypes().isEmpty());
        }

        // 关键条目抽核（核对记录的机器化锚点）
        assertRule(ObjectTableWidget.class, "objectSetVar", VariableType.OBJECT_SET);
        assertRule(ObjectListWidget.class, "objectSetVar", VariableType.OBJECT_SET);
        assertRule(ChartXYWidget.class, "layers[].dataSourceVar", VariableType.OBJECT_SET);
        assertRule(FilterListWidget.class, "objectSetVar", VariableType.OBJECT_SET);
        assertRule(FilterListWidget.class, "filterOutputVar", VariableType.OBJECT_SET_FILTER);
        assertRule(TimelineWidget.class, "layers[].dataSourceVar", VariableType.OBJECT_SET);
        assertRule(TimelineWidget.class, "layers[].selectionVar", VariableType.OBJECT_SET);
    }

    private static void assertRule(Class<?> host, String path, VariableType expected) {
        List<VariableType> types = ConfigValidator.BINDING_RULES.stream()
                .filter((r) -> r.hostImpl() == host && r.fieldPath().equals(path))
                .findFirst()
                .map((r) -> List.copyOf(r.expectedTypes()))
                .orElseThrow(() -> new AssertionError("规则表缺条目: " + host.getSimpleName() + "." + path));
        Assert.assertEquals(host.getSimpleName() + "." + path + " 期望类型", List.of(expected), types);
    }

    // ===================================================================
    //  extractBindings：真实 widget 实例上的反射提取（不依赖 TIS）
    // ===================================================================

    @Test
    public void testExtractBindingsFromObjectTableWidget() {
        ObjectTableWidget widget = new ObjectTableWidget();
        widget.id = "w_order_table";
        widget.objectSetVar = "order_objects";
        widget.activeObjectVar = "current_row";   // activeObjectVar 提取
        widget.selectedObjectsVar = null;          // 未绑定（可选）→ 不产出条目

        List<WidgetBinding> bindings = ConfigValidator.extractBindings(widget.id, widget);
        // 规则表里 ObjectTableWidget 有 3 条；未绑定的 1 条不产出
        Assert.assertEquals(2, bindings.size());
        Map<String, String> byField = bindings.stream().collect(
                Collectors.toMap(WidgetBinding::fieldPath, WidgetBinding::varId));
        Assert.assertEquals("order_objects", byField.get("objectSetVar"));
        Assert.assertEquals("current_row", byField.get("activeObjectVar"));
        // 每条都带 impl 与 widgetId
        Assert.assertTrue(bindings.stream().allMatch(
                (b) -> b.widgetImpl().equals(ObjectTableWidget.class.getName())
                        && b.widgetId().equals("w_order_table")));
    }

    @Test
    public void testExtractBindingsFromChartLayers() {
        ChartLayer layer0 = new ChartLayer();
        layer0.dataSourceVar = "order_objects";
        layer0.selectionAsFilterVar = "order_filter";
        ChartLayer layer1 = new ChartLayer();
        layer1.dataSourceVar = "customer_objects";   // selectionAsFilterVar 留空（合法）

        ChartXYWidget widget = new ChartXYWidget();
        widget.id = "w_chart";
        widget.layers.addAll(List.of(layer0, layer1));

        List<WidgetBinding> bindings = ConfigValidator.extractBindings(widget.id, widget);
        Assert.assertEquals("嵌套路径逐元素提取（layer1 的 selectionAsFilterVar 留空不产出）",
                3, bindings.size());

        List<String> paths = bindings.stream().map(WidgetBinding::fieldPath).distinct().collect(Collectors.toList());
        Assert.assertEquals(List.of("layers[].dataSourceVar", "layers[].selectionAsFilterVar"), paths);

        Assert.assertTrue(bindings.stream().anyMatch(
                (b) -> b.fieldPath().equals("layers[].dataSourceVar") && b.varId().equals("customer_objects")));
        Assert.assertTrue(bindings.stream().anyMatch(
                (b) -> b.fieldPath().equals("layers[].selectionAsFilterVar") && b.varId().equals("order_filter")));
    }

    @Test
    public void testExtractBindingsUnregisteredWidgetYieldsNothing() {
        // 规则表外 widget（如 HeaderTextWidget，标量绑定暂不收录）→ 不产出条目
        // （与 validateBindings 的表外跳过同口径）
        com.qlangtech.tis.plugin.ontology.workshop.widget.impl.HeaderTextWidget header =
                new com.qlangtech.tis.plugin.ontology.workshop.widget.impl.HeaderTextWidget();
        header.id = "w_header";
        Assert.assertTrue(ConfigValidator.extractBindings(header.id, header).isEmpty());

        // 表内 widget 照常提取
        FilterListWidget widget = new FilterListWidget();
        widget.id = "w_filter";
        widget.objectSetVar = "order_objects";
        Assert.assertEquals(1, ConfigValidator.extractBindings(widget.id, widget).size());
    }

    // ===================================================================
    //  validateBindings：引用存在性 + 类型匹配
    // ===================================================================

    private static Map<String, VariableType> varPool() {
        Map<String, VariableType> pool = new HashMap<>();
        pool.put("order_objects", VariableType.OBJECT_SET);
        pool.put("orders_timeline", VariableType.TIME_SERIES_SET);
        pool.put("order_filter", VariableType.OBJECT_SET_FILTER);
        return pool;
    }

    @Test
    public void testValidBindingsPass() {
        List<WidgetBinding> bindings = List.of(
                new WidgetBinding("w_table", ObjectTableWidget.class.getName(), "objectSetVar", "order_objects"),
                new WidgetBinding("w_chart", ChartXYWidget.class.getName(), "layers[].dataSourceVar", "order_objects"),
                new WidgetBinding("w_chart", ChartXYWidget.class.getName(), "layers[].selectionAsFilterVar", "order_filter"),
                // Timeline 多图层改造：数据源与选中写回都在图层上，且只接受 OBJECT_SET
                // （TIME_SERIES_SET 顶层绑定已删，Palantir Timeline 只吃 object set）
                new WidgetBinding("w_timeline", TimelineWidget.class.getName(), "layers[].dataSourceVar", "order_objects"),
                new WidgetBinding("w_timeline", TimelineWidget.class.getName(), "layers[].selectionVar", "order_objects"));
        Assert.assertTrue("全部合法绑定应通过: " + errorsText(bindings),
                VALIDATOR.validateBindings(bindings, varPool()).isEmpty());
    }

    @Test
    public void testDanglingReference() {
        List<WidgetBinding> bindings = List.of(
                new WidgetBinding("w_table", ObjectTableWidget.class.getName(), "objectSetVar", "ghost_var"));
        List<ConfigValidator.ValidationError> errors = VALIDATOR.validateBindings(bindings, varPool());
        Assert.assertEquals(1, errors.size());
        String msg = errors.get(0).message();
        Assert.assertTrue("应报「不存在的变量」: " + msg, msg.contains("不存在的变量"));
        Assert.assertTrue("错误应列出可用变量清单（修复环回喂用）: " + msg, msg.contains("可用变量清单"));
        Assert.assertEquals("ghost_var", errors.get(0).instanceId());
    }

    @Test
    public void testTypeMismatch() {
        // ObjectTableWidget.objectSetVar 绑了 TIME_SERIES_SET 变量
        List<WidgetBinding> bindings = List.of(
                new WidgetBinding("w_table", ObjectTableWidget.class.getName(), "objectSetVar", "orders_timeline"));
        List<ConfigValidator.ValidationError> errors = VALIDATOR.validateBindings(bindings, varPool());
        Assert.assertEquals(1, errors.size());
        String msg = errors.get(0).message();
        Assert.assertTrue("应报需要类型: " + msg, msg.contains("[OBJECT_SET]"));
        Assert.assertTrue("应报实际类型: " + msg, msg.contains("TIME_SERIES_SET"));
        Assert.assertTrue("应定位到 widget 与字段: " + msg,
                msg.contains("w_table") && msg.contains("objectSetVar"));
    }

    @Test
    public void testUnregisteredBindingSkipped() {
        // 规则表外的 widgetImpl / fieldPath → 跳过不报
        List<WidgetBinding> bindings = List.of(
                new WidgetBinding("w_x", "com.example.NotAWidget", "objectSetVar", "ghost_var"),
                new WidgetBinding("w_table", ObjectTableWidget.class.getName(), "unknownField", "ghost_var"),
                new WidgetBinding("w_table", ObjectTableWidget.class.getName(), "objectSetVar", ""));
        Assert.assertTrue("表外 / 空绑定应跳过",
                VALIDATOR.validateBindings(bindings, varPool()).isEmpty());
    }

    // ===================================================================
    //  validateDefinitionConfigs（需 TIS descriptor 运行期）
    // ===================================================================

    @Test
    public void testDefinitionConfigLegalComboPasses() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ObjectSetVariable variable = new ObjectSetVariable();
        variable.name = "order_objects";
        variable.definitionConfig = new ObjectSetDefinitionConfig();
        ((ObjectSetDefinitionConfig) variable.definitionConfig).objectType = "Order";

        Assert.assertTrue(VALIDATOR.validateDefinitionConfigs(List.of(variable)).isEmpty());
    }

    @Test
    public void testDefinitionConfigIllegalComboRejected() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        // BOOLEAN 变量 × ObjectSetDefinitionConfig（「对象集合定义」只能产出 OBJECT_SET）→ 越界
        BooleanVariable variable = new BooleanVariable();
        variable.name = "is_vip";
        variable.definitionConfig = new ObjectSetDefinitionConfig();

        List<ConfigValidator.ValidationError> errors = VALIDATOR.validateDefinitionConfigs(List.of(variable));
        Assert.assertEquals(1, errors.size());
        String msg = errors.get(0).message();
        Assert.assertTrue("应点明变量与类型: " + msg, msg.contains("is_vip") && msg.contains("BOOLEAN"));
        Assert.assertTrue("应点明违规定义方式: " + msg, msg.contains("ObjectSetDefinitionConfig"));
        Assert.assertTrue("应列出允许的定义方式: " + msg, msg.contains("允许的定义方式"));
    }

    @Test
    public void testDefinitionConfigMissingRejected() {
        // 不依赖 TIS：缺 definitionConfig 的分支在 getDescriptor 之前拦截
        ObjectSetVariable variable = new ObjectSetVariable();
        variable.name = "broken_var";
        variable.definitionConfig = null;

        List<ConfigValidator.ValidationError> errors = VALIDATOR.validateDefinitionConfigs(List.of(variable));
        Assert.assertEquals(1, errors.size());
        Assert.assertTrue(errors.get(0).message().contains("缺少 definitionConfig"));
    }

    // ===================================================================
    //  混合场景：identity + bindings + definitionConfig 三类错误并存
    // ===================================================================

    @Test
    public void testMixedValidationCategoriesCoexist() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        ConfigValidator validator = new ConfigValidator();
        // identity：批内重名
        List<ConfigValidator.ValidationError> idErrors = validator.validateIdentities(
                List.of(new ConfigValidator.IdentityRef("order_objects", "variable"),
                        new ConfigValidator.IdentityRef("order_objects", "variable")),
                Map.of());
        // bindings：类型不匹配
        List<ConfigValidator.ValidationError> bindErrors = validator.validateBindings(
                List.of(new WidgetBinding("w", ObjectTableWidget.class.getName(),
                        "objectSetVar", "orders_timeline")),
                varPool());
        // definitionConfig：非法组合
        BooleanVariable variable = new BooleanVariable();
        variable.name = "is_vip";
        variable.definitionConfig = new ObjectSetDefinitionConfig();
        List<ConfigValidator.ValidationError> defErrors = validator.validateDefinitionConfigs(List.of(variable));

        Assert.assertEquals(1, idErrors.size());
        Assert.assertEquals(1, bindErrors.size());
        Assert.assertEquals(1, defErrors.size());
        // 三个类别的错误消息互不重叠、各自可读
        Assert.assertTrue(idErrors.get(0).message().contains("重复"));
        Assert.assertTrue(bindErrors.get(0).message().contains("[OBJECT_SET]"));
        Assert.assertTrue(defErrors.get(0).message().contains("不允许定义方式"));
    }

    private static String errorsText(List<WidgetBinding> bindings) {
        return VALIDATOR.validateBindings(bindings, varPool()).stream()
                .map(ConfigValidator.ValidationError::message)
                .collect(Collectors.joining("；"));
    }
}
