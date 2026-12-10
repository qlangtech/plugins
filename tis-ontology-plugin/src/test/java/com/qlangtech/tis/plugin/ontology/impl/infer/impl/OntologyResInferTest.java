package com.qlangtech.tis.plugin.ontology.impl.infer.impl;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.VariableDefinitionConfig;
import org.apache.commons.io.IOUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * {@link OntologyResInfer} off/on 两态多态契约测试。
 *
 * <p>刻意不触 descriptor 扫描（无需 --add-opens，见构建环境坑备忘），
 * 资源契约用直接读 classpath json 断言。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class OntologyResInferTest {

    @Test
    public void testOff() {
        OntologyResInferOff off = new OntologyResInferOff();
        Assert.assertFalse(off.enable());
        Assert.assertNull(off.getPrompt());
        Assert.assertEquals("off", new OntologyResInferOff.DefaultDescriptor().getDisplayName());
    }

    @Test
    public void testValueTypeInferOn() {
        ValueTypeInferOn on = new ValueTypeInferOn();
        Assert.assertTrue(on.enable());
        on.prompt = "test-value-type-prompt";
        Assert.assertEquals("test-value-type-prompt", on.getPrompt());
        Assert.assertEquals("on", new ValueTypeInferOn.DefaultDescriptor().getDisplayName());
    }

    @Test
    public void testSharedPropertyInferOn() {
        SharedPropertyInferOn on = new SharedPropertyInferOn();
        Assert.assertTrue(on.enable());
        on.prompt = "test-shared-property-prompt";
        Assert.assertEquals("test-shared-property-prompt", on.getPrompt());
        Assert.assertEquals("on", new SharedPropertyInferOn.DefaultDescriptor().getDisplayName());
    }

    /**
     * On 子类 json 默认提示词表达式契约：dftVal 必须指向
     * {@code OntologyResourceInferenceConfig} 中与本类对应的静态配置 getter
     * （Groovy 求值机制：PropertyType#buildPropertyTypes 对以 TSEARCH_PACKAGE
     * 开头的 dftVal 走 scriptEval）。
     */
    @Test
    public void testOnSubclassJsonDftValContract() {
        Assert.assertEquals(
                "com.qlangtech.tis.plugin.ontology.impl.infer.OntologyResourceInferenceConfig.valueType.getPrompt()",
                loadJsonResource("ValueTypeInferOn.json").getJSONObject("prompt").getString("dftVal"));

        Assert.assertEquals(
                "com.qlangtech.tis.plugin.ontology.impl.infer.OntologyResourceInferenceConfig.sharedPropertyConfig.getPrompt()",
                loadJsonResource("SharedPropertyInferOn.json").getJSONObject("prompt").getString("dftVal"));
    }

    /**
     * 宿主 json 契约：两个多态字段 dftVal 必须逐字为 "off"，
     * 匹配 {@link OntologyResInferOff.DefaultDescriptor#getDisplayName()}
     * （前端按 displayName 匹配选中默认实现，写错会静默落到 On 实现）。
     */
    @Test
    public void testHostJsonDftValOffContract() {
        JSONObject hostJson = loadJsonResource(
                "/com/qlangtech/tis/plugin/ontology/impl/infer/InferOntologyFromLLMStep2Prompt.json");

        Assert.assertEquals("off", hostJson.getJSONObject("valueTypeInfer").getString("dftVal"));
        Assert.assertEquals("off", hostJson.getJSONObject("sharedPropertyInfer").getString("dftVal"));
        // 旧字段条目已删
        Assert.assertFalse(hostJson.containsKey("enableValueTypeInfer"));
        Assert.assertFalse(hostJson.containsKey("valueTypePrompt"));
        Assert.assertFalse(hostJson.containsKey("enableSharedPropertyInfer"));
        Assert.assertFalse(hostJson.containsKey("sharedPropertyPrompt"));
    }

    /**
     * 候选裁剪契约（消费方 {@code PropertyType.applicableDescriptors} 的 subDescEnumFilter）：
     * valueTypeInfer 字段只放行 Off + ValueTypeOn；sharedPropertyInfer 只放行 Off + SharedPropertyOn。
     */
    @Test
    public void testDescFilter() {
        List<Descriptor> candidates = List.of(
                new OntologyResInferOff.DefaultDescriptor()
                , new ValueTypeInferOn.DefaultDescriptor()
                , new SharedPropertyInferOn.DefaultDescriptor());

        // valueTypeInfer 字段口径：Off + ValueTypeOn 命中 2 个（SharedPropertyOn 被滤掉）
        Assert.assertEquals(2, OntologyResInfer.descFilter(candidates
                , OntologyResInferOff.DefaultDescriptor.class
                , ValueTypeInferOn.DefaultDescriptor.class).size());

        Assert.assertEquals(2, OntologyResInfer.descFilter(candidates
                , OntologyResInferOff.DefaultDescriptor.class
                , SharedPropertyInferOn.DefaultDescriptor.class).size());

        // 放行口径按 assignable 判定：全部拒绝时返回空集
        Assert.assertTrue(OntologyResInfer.descFilter(candidates
                , ValueTypeInferOn.DefaultDescriptor.class).stream()
                .allMatch((d) -> d instanceof ValueTypeInferOn.DefaultDescriptor));
    }

    /**
     * 共享 API {@code PluginExtraProps.Props#setDescFilter} 正向契约：
     * 生成的 subDescEnumFilter 脚本须为 {@code return <host>.descFilter(desc, <param>.class...);}
     * 形态，且逐字包含本类 descFilter 引用与两个放行类型的 .class 字面量。
     */
    @Test
    public void testPropsSetDescFilter() {
        PluginExtraProps.Props props = new PluginExtraProps.Props(new JSONObject()) //
                .setDescFilter(OntologyResInfer.class //
                        , OntologyResInferOff.DefaultDescriptor.class //
                        , ValueTypeInferOn.DefaultDescriptor.class);

        String script = props.getProps().getString(PluginExtraProps.KEY_ENUM_FILTER);
        Assert.assertEquals(
                "return " + OntologyResInfer.class.getName() + ".descFilter(desc, "
                        + OntologyResInferOff.DefaultDescriptor.class.getName() + ".class, "
                        + ValueTypeInferOn.DefaultDescriptor.class.getName() + ".class);",
                script);
    }

    /**
     * 参数对齐契约（setDescFilter 反射校验第二个维度）：host 存在 descFilter 方法但
     * <b>实参个数与形参对不上</b>须即刻抛 IllegalStateException——不等到表单渲染期
     * Groovy 编译/执行才炸（descFilter 形参固定 1 个候选列表 + 1 个 varargs Class，
     * 传 1 个实参 + 1 个不兼容类型实参都在负向覆盖内）。
     */
    @Test
    public void testPropsSetDescFilterArgMismatch() {
        // 个数不匹配：descFilter 只接受 varargs Class 清单，传一个枚举常量对不上
        try {
            new PluginExtraProps.Props(new JSONObject()) //
                    .setDescFilter(OntologyResInfer.class, VariableType.STRING);
            Assert.fail("enum constant can not assign to Class varargs, IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("descFilter"));
        }

        // 类型不匹配：OntologyResInfer.descFilter 形参是 Class，传枚举常量对不上
        try {
            new PluginExtraProps.Props(new JSONObject()) //
                    .setDescFilter(VariableDefinitionConfig.class, "applicableDefinitions",
                            OntologyResInferOff.DefaultDescriptor.class);
            Assert.fail("Class literal can not assign to VariableType parameter, IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("applicableDefinitions"));
        }
    }

    /**
     * 显式方法名变体契约：过滤方法名不叫 descFilter（如 applicableDefinitions）时，
     * 枚举常量实参须编成 {@code EnumClass.CONSTANT} 字面量；desc 恒为第 0 实参
     * （{@code applicableDefinitions} 的候选列表形参已在首位）。
     */
    @Test
    public void testPropsSetDescFilterExplicitMethodName() {
        PluginExtraProps.Props props = new PluginExtraProps.Props(new JSONObject()) //
                .setDescFilter(VariableDefinitionConfig.class, "applicableDefinitions", VariableType.STRING);

        String script = props.getProps().getString(PluginExtraProps.KEY_ENUM_FILTER);
        Assert.assertEquals(
                "return " + VariableDefinitionConfig.class.getName() + ".applicableDefinitions(desc, "
                        + VariableType.class.getName() + "." + VariableType.STRING.name() + ");",
                script);
    }

    /**
     * 负向契约：host 上没有名为 descFilter 的 public static 方法须即刻抛 IllegalStateException
     * （fail-fast，不等到表单渲染期的 Groovy 编译才炸）。
     */
    @Test
    public void testPropsSetDescFilterHostMethodMissing() {
        try {
            new PluginExtraProps.Props(new JSONObject()).setDescFilter(String.class);
            Assert.fail("String has no static 'descFilter' method, IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("descFilter"));
        }
    }

    private static JSONObject loadJsonResource(String path) {
        String res;
        if (path.startsWith("/")) {
            res = path;
        } else {
            res = "/com/qlangtech/tis/plugin/ontology/impl/infer/impl/" + path;
        }
        try (var in = OntologyResInferTest.class.getResourceAsStream(res)) {
            return JSONObject.parseObject(IOUtils.toString(in, StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("load json resource failed:" + res, e);
        }
    }
}
