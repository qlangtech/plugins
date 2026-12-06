package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.ValueChangePipe;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.FunctionBackedRule;
import com.qlangtech.tis.runtime.module.action.IParamGetter;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.junit.Assert;
import org.junit.Test;

import java.io.InputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * {@link FunctionConfig} / {@link FunctionBackedRule} 的 functionId 下拉与 inputs 形参级联契约。
 *
 * <p>与 {@code TestActionRuleRidCascade} 同一套三处独立约定，任何一处漏改都是静默失效
 * （表单照常打开、候选恒空或行集不重建）：
 * <ol>
 *   <li>两处 {@code functionId} 必须是 {@code SELECTABLE} 且 descriptor 登记
 *       {@code registerSelectOptions}，否则 {@code DescriptorsJSON#getSelectOptions} 抛
 *       「has not been register」，整张表单打不开；</li>
 *   <li>{@code inputs} 必须是 {@code MULTI_DESCRIBLE_PLUGIN}，元素类
 *       {@link FunctionInputBindingConfig} 必须 implements {@code MultiDescribleElement}
 *       且 {@code parameter} 兼作 identity（行按 identityValue 匹配复用）；</li>
 *   <li>宿主必须登记 {@code valueChangePipe("functionId", "inputs")}（Shape-1 整表重建），
 *       toField 必须是 List 字段本身（无 {@code []} 后缀），render 降级路径必须返回空列表
 *       而不是 null / 异常。</li>
 * </ol>
 */
public class TestFunctionConfigFunctionBinding {

    @Test
    public void functionIdFieldsAreSelectable() {
        assertSelectable(FunctionConfig.class, FunctionConfig.KEY_FUNCTION_ID);
        assertSelectable(FunctionBackedRule.class, "functionId");
    }

    @Test
    public void inputsFieldContract() {
        FormField formField = fieldOf(FunctionConfig.class, FunctionConfig.KEY_INPUTS);
        Assert.assertEquals("inputs 必须是 MULTI_DESCRIBLE_PLUGIN：无 type 时按纯文本渲染，"
                + "形参绑定行没有结构化表单", FormFieldType.MULTI_DESCRIBLE_PLUGIN, formField.type());
        Assert.assertEquals("desClazz 必须指向 FunctionInputBindingConfig（不是留给 SQL 的 FunctionParamConfig）",
                FunctionInputBindingConfig.class, formField.desClazz());

        Assert.assertTrue("元素类必须 implements IPluginStore.MultiDescribleElement："
                        + "TestWidgetFieldStructure#everyMultiDescriblePluginFieldElementImplementsContract 会扫到本字段",
                IPluginStore.MultiDescribleElement.class.isAssignableFrom(FunctionInputBindingConfig.class));

        FunctionInputBindingConfig row = new FunctionInputBindingConfig();
        row.parameter = "amount";
        Assert.assertEquals("identityValue() 必须返回 parameter：前端换选函数重建行集时按它匹配复用旧行",
                "amount", row.identityValue());

        int identityCount = 0;
        for (Field field : FunctionInputBindingConfig.class.getFields()) {
            FormField ff = field.getAnnotation(FormField.class);
            if (ff != null && ff.identity()) {
                identityCount++;
            }
        }
        Assert.assertEquals("元素类必须恰好一个 identity=true 字段（行记录键，被级联整表重建按它匹配）", 1, identityCount);
    }

    @Test
    public void functionIdCascadesToInputsWholeList() {
        Descriptor<?> descriptor = new FunctionConfig.DefaultDescriptor();

        ValueChangePipe pipe = descriptor.getValueChangePipe(FunctionConfig.KEY_FUNCTION_ID, false);
        Assert.assertNotNull("FunctionConfig 必须登记 functionId 的级联管道："
                + "否则换选函数时行集不重建，残留的是上一个函数的形参绑定", pipe);
        Assert.assertEquals(FunctionConfig.KEY_FUNCTION_ID, pipe.getFromField());
        Assert.assertEquals("Shape-1 的 toField 必须是 List 字段本身（无 [] 后缀）："
                        + "整表重建，不是逐行改候选",
                List.of(FunctionConfig.KEY_INPUTS), Arrays.asList(pipe.getToField()));

        // enumerable picker（「设置」勾选框）靠这个反查把 functionId 收进 httpProcess 相关字段白名单，
        // 查不到则 getEnumableCandidateSet 里 host.functionId 恒 null、候选恒空
        Assert.assertTrue("getValueChangeFromFieldKeys 必须能由 inputs 反查到 functionId",
                descriptor.getValueChangeFromFieldKeys(FunctionConfig.KEY_INPUTS)
                        .contains(FunctionConfig.KEY_FUNCTION_ID));
    }

    /**
     * render 的两条降级路径都必须返回空列表（不是 null、不抛异常）：
     * null 会让 PluginAction 的 Collectors.toMap NPE，抛异常会让整张表单打不开。
     */
    @Test
    public void renderDegradesToEmptyInsteadOfThrowing() {
        ValueChangePipe pipe = new FunctionConfig.DefaultDescriptor()
                .getValueChangePipe(FunctionConfig.KEY_FUNCTION_ID, false);

        // 路径一：还没选函数（fromField 值为空）
        Map<String, List<? extends IdentityName>> emptySource = pipe.render(
                UploadPluginMeta.parse("test"), paramGetterReturning(""));
        Assert.assertNotNull("未选函数时 render 结果不应为 null", emptySource.get(FunctionConfig.KEY_INPUTS));
        Assert.assertTrue("未选函数时 inputs 行集应为空",
                emptySource.get(FunctionConfig.KEY_INPUTS).isEmpty());

        // 路径二：裸单测环境没有 domain 上下文，函数加载必然失败
        Map<String, List<? extends IdentityName>> noContext = pipe.render(
                UploadPluginMeta.parse("test"), paramGetterReturning("anyFunction"));
        Assert.assertNotNull("上下文缺失时 render 结果不应为 null", noContext.get(FunctionConfig.KEY_INPUTS));
        Assert.assertTrue("上下文缺失时 inputs 行集应降级为空（渲染期降级，不阻断表单）",
                noContext.get(FunctionConfig.KEY_INPUTS).isEmpty());
    }

    @Test
    public void selectOptionsAreRegistered() {
        assertSelectOptionsRegistered(new FunctionConfig.DefaultDescriptor(), FunctionConfig.KEY_FUNCTION_ID);
        assertSelectOptionsRegistered(new FunctionBackedRule.DefaultDescriptor(), "functionId");
        assertSelectOptionsRegistered(new FunctionInputBindingConfig.DftDescriptor(),
                FunctionInputBindingConfig.KEY_VARIABLE_ID);
    }

    @Test
    public void enumerableSetEnabledOnDirectHost() {
        MultiDescribleElementSetSelector.MultiDescribleElementDescriptor.EnumableSetCfg cfg =
                new FunctionInputBindingConfig.DftDescriptor().getEnumableSetCfg();
        Assert.assertTrue("必须启用 enumerable set：手动添加也只能从函数声明形参里勾选，"
                + "open set 会放开自由行，parameter 的值域约束就被绕过了", cfg.isEnumableSet());
        Assert.assertEquals("候选依赖直接宿主 FunctionConfig（depth 0）："
                        + "它的 functionId 已由宿主 pipe（toField 恰为 inputs）收进白名单",
                0, cfg.getItemDependencyDepth());
    }

    @Test
    public void elementJsonDeclaresBareSelectableFields() {
        JSONObject elementJson = loadJson(FunctionInputBindingConfig.class, "FunctionInputBindingConfig.json");
        Assert.assertNotNull(elementJson.getJSONObject(FunctionInputBindingConfig.KEY_PARAMETER));
        Assert.assertNotNull(elementJson.getJSONObject(FunctionInputBindingConfig.KEY_VARIABLE_ID));
        Assert.assertNull("variableId 的候选来自 registerSelectOptions，json 里不得写死 enum",
                elementJson.getJSONObject(FunctionInputBindingConfig.KEY_VARIABLE_ID).get("enum"));

        JSONObject hostJson = loadJson(FunctionConfig.class, "FunctionConfig.json");
        Assert.assertNotNull(hostJson.getJSONObject(FunctionConfig.KEY_FUNCTION_ID));
        Assert.assertNull("functionId 同样不得写死 enum（候选是运行时函数库）",
                hostJson.getJSONObject(FunctionConfig.KEY_FUNCTION_ID).get("enum"));
    }

    private static IParamGetter paramGetterReturning(String functionId) {
        return new IParamGetter() {
            @Override
            public String getString(String key) {
                return FunctionConfig.KEY_FUNCTION_ID.equals(key) ? functionId : null;
            }
        };
    }

    private static void assertSelectable(Class<?> clazz, String fieldName) {
        FormField formField = fieldOf(clazz, fieldName);
        Assert.assertEquals(clazz.getSimpleName() + "." + fieldName
                        + " 必须是 SELECTABLE：INPUTTEXT 时候选无处落地，用户回到手打函数名，"
                        + "typo 或已删函数只在执行期暴露（而执行引擎尚未落地）",
                FormFieldType.SELECTABLE, formField.type());
    }

    private static void assertSelectOptionsRegistered(Descriptor<?> descriptor, String fieldName) {
        try {
            List<?> options = descriptor.getSelectOptions(fieldName);
            Assert.assertNotNull(descriptor.getClass().getSimpleName() + "." + fieldName + " 候选不应为 null"
                    + "（裸单测环境应降级为空列表）", options);
        } catch (IllegalStateException e) {
            Assert.assertFalse(descriptor.getClass().getSimpleName() + "." + fieldName + " 未 registerSelectOptions："
                            + e.getMessage(),
                    String.valueOf(e.getMessage()).contains("has not been register"));
        }
    }

    private static JSONObject loadJson(Class<?> clazz, String jsonFile) {
        try (InputStream is = clazz.getResourceAsStream(jsonFile)) {
            Assert.assertNotNull("找不到插件描述文件：" + jsonFile, is);
            return JSONObject.parseObject(new String(is.readAllBytes(), StandardCharsets.UTF_8));
        } catch (java.io.IOException e) {
            throw new AssertionError("读取 " + jsonFile + " 失败", e);
        }
    }

    private static FormField fieldOf(Class<?> clazz, String name) {
        try {
            FormField formField = clazz.getField(name).getAnnotation(FormField.class);
            Assert.assertNotNull(clazz.getSimpleName() + "." + name + " 上没有 @FormField", formField);
            return formField;
        } catch (NoSuchFieldException e) {
            throw new AssertionError(clazz.getSimpleName() + " 上找不到字段 " + name, e);
        }
    }
}
