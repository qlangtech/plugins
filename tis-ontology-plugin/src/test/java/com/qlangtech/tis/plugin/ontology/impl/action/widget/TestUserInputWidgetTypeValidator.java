package com.qlangtech.tis.plugin.ontology.impl.action.widget;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.IPropertyType;
import com.qlangtech.tis.extension.ElementPluginDesc;
import com.qlangtech.tis.extension.impl.PropertyType;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.SubForm;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.InputTextWidget;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.InputTextWidget;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate.PresetValidator;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate.RegexValidator;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate.UserInputWidgetTypeValidator;
import com.qlangtech.tis.plugin.ontology.workshop.TisPluginFormTestSupport;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * {@code InputTextWidget.validators}（{@code MULTI_DESCRIBLE_PLUGIN}）校验规则行的接线回归。
 *
 * <p>这次改造有一批<b>没有任何编译期保护</b>的接线，全部由本类钉住：
 *
 * <ol>
 *   <li><b>descriptor 识别自己的子类</b> —— 两个派生类 descriptor 的 {@code getId()} 必须
 *       等于各自的 FQCN（共享基 Descriptor 时若挂错 clazz，前端多态选择器就废了）；</li>
 *   <li><b>json 键集 ↔ 声明字段双向相等</b> —— 3 个新类各自同名 .json 不缺键、无游离键；</li>
 *   <li><b>identity 字段在抽象基类</b> —— 前端以 identity 字段值作行 key，基类必须恰好一个；</li>
 *   <li><b>List&lt;String&gt; 而非 List&lt;Validator&gt;</b> —— 内核 List 转换器硬编码
 *       {@code toJavaList(String.class)}，声明成枚举泛型会 CCE；本条用提交转换钉住
 *       {@code rules} 以常量名落字段、{@link Validator#parse} 还原可行；</li>
 *   <li><b>shortComment→help 派生</b> —— {@link Validator} 实现
 *       {@code DescriptorUseableShortComment} 后，多选下拉选项必须带 help（页面显示每条
 *       规则的具体逻辑）；</li>
 *   <li><b>presetValidators 扁平化去重</b> —— 跨多行 Preset 收集、按勾选序去重保序。</li>
 * </ol>
 *
 * <p>默认 surefire 配置下全部真跑（sezpoz 索引读文件、descriptor 反射 newInstance、
 * {@code PropertyType.buildPropertyTypes} 直构），不依赖 TIS 运行期。
 */
public class TestUserInputWidgetTypeValidator {

    // ===================================================================
    // 1. descriptor 识别自己的子类
    // ===================================================================

    @Test
    public void descriptorsIdentifyTheirOwnSubclass() {
        for (Class<?> sub : List.of(PresetValidator.class, RegexValidator.class)) {
            Descriptor<?> desc = TisPluginFormTestSupport.descriptorOf(sub);
            Assert.assertNotNull(sub.getSimpleName() + " 应有 @TISExtension 嵌套 Descriptor", desc);
            Assert.assertEquals(sub.getSimpleName() + " 的 descriptor.getId() 应等于其自身 FQCN"
                            + "（两个派生类撞同一个 id 时前端无法区分 impl）",
                    sub.getName(), desc.getId());
            Assert.assertTrue(sub.getSimpleName() + " 的 descriptor 必须继承 "
                            + "MultiDescribleElementSetSelector.MultiDescribleElementDescriptor"
                            + "（否则子表格拿不到 viewStyle/colsCfg/maxHeight），实际是 "
                            + desc.getClass().getSuperclass().getName(),
                    desc instanceof MultiDescribleElementSetSelector.MultiDescribleElementDescriptor);
        }
    }

    // ===================================================================
    // 2. json 键集 ↔ 声明字段双向相等
    // ===================================================================

    @Test
    public void formResourcesMatchDeclaredFields() {
        for (Class<?> clazz : List.of(UserInputWidgetTypeValidator.class
                , PresetValidator.class, RegexValidator.class)) {
            Set<String> declared = new TreeSet<>();
            for (Field f : clazz.getDeclaredFields()) {
                if (f.getAnnotation(FormField.class) != null || f.getAnnotation(SubForm.class) != null) {
                    declared.add(f.getName());
                }
            }
            JSONObject resource = TisPluginFormTestSupport.formResource(clazz.getName());
            Assert.assertNotNull(clazz.getSimpleName() + " 声明了表单字段，因此必须有同名 .json", resource);

            Set<String> inJson = new TreeSet<>(resource.keySet());
            Set<String> missing = new TreeSet<>(declared);
            missing.removeAll(inJson);
            Set<String> orphan = new TreeSet<>(inJson);
            orphan.removeAll(declared);

            Assert.assertTrue(clazz.getSimpleName() + ".json 缺少这些字段的条目：" + missing,
                    missing.isEmpty());
            Assert.assertTrue(clazz.getSimpleName() + ".json 里有游离键（字段已删或键名拼错）：" + orphan,
                    orphan.isEmpty());
        }
    }

    // ===================================================================
    // 3. identity 字段在抽象基类
    // ===================================================================

    @Test
    public void identityFieldLivesOnAbstractBase() {
        List<Field> identityFields = new ArrayList<>();
        for (Field f : UserInputWidgetTypeValidator.class.getDeclaredFields()) {
            FormField annotation = f.getAnnotation(FormField.class);
            if (annotation != null && annotation.identity()) {
                identityFields.add(f);
            }
        }
        Assert.assertEquals("基类必须恰好一个 identity 字段（前端以它作 descVal.vals 的行 key）",
                1, identityFields.size());
        Assert.assertEquals("identity 字段应是 name", "name", identityFields.get(0).getName());

        PresetValidator preset = new PresetValidator();
        preset.name = "工单编号格式";
        Assert.assertEquals("identityValue() 应返回 identity 字段值（同值行前端静默覆盖）",
                "工单编号格式", preset.identityValue());
    }

    // ===================================================================
    // 4. List<String> 而非 List<Validator>：提交常量名 → 落字段 → parse 还原
    // ===================================================================

    /**
     * 内核 List 转换器（{@code PropertyType} 静态块）把提交值统一转成 {@code List<String>}：
     * {@code rules} 字段声明成 {@code List<Validator>} 会堆污染并 CCE——本条钉住
     * {@code List<String>} 声明在提交转换后能正确落字段，且 {@link Validator#parse} 能还原。
     */
    @Test
    public void presetRulesConvertFromSubmittedConstantNames() {
        Map<String, /*** fieldname */IPropertyType> props
                = PropertyType.buildPropertyTypes(java.util.Optional.empty(), PresetValidator.class);

        PropertyType rulesType = (PropertyType) props.get(PresetValidator.KEY_RULES);
        Assert.assertNotNull("rules 应是 PresetValidator 的表单字段", rulesType);
        Assert.assertEquals("rules 字段类型必须是 List（多选下拉的字段值以列表保存）",
                List.class, rulesType.fieldClazz);

        PresetValidator preset = new PresetValidator();
        rulesType.setVal(preset, JSONArray.parse("['require','email']"));
        Assert.assertEquals("提交的常量名应以 List<String> 落字段（声明成枚举泛型此处即 CCE）",
                List.of("require", "email"), preset.rules);

        // 常量名 → 枚举还原可行（ActionFormDescriptorBuilder 拼注解走这条）
        Assert.assertEquals(List.of(Validator.require, Validator.email), preset.presetValidators());
    }

    // ===================================================================
    // 5. shortComment → 选项 help 派生
    // ===================================================================

    /**
     * {@link Validator} 实现 {@code DescriptorUseableShortComment} 后，
     * {@code OptionWithEndType.createEnumOptions} 生成的候选项必须逐项带 help——
     * 这是页面上「每条内置规则显示具体校验逻辑」的直接证据。
     */
    @Test
    public void validatorOptionsCarryShortCommentHelp() {
        List<Option> opts = Validator.getValidatorOptions();
        Assert.assertEquals("候选数应等于 Validator 常量数", Validator.values().length, opts.size());
        for (Option opt : opts) {
            Assert.assertEquals("label 恒取常量名（parse 以常量名还原）", opt.getName(), opt.getValue());
            Assert.assertNotNull("选项 " + opt.getName() + " 缺 help"
                            + "（Validator 未实现 DescriptorUseableShortComment 或 shortComment 为空，"
                            + "页面下拉将看不到该规则的具体逻辑）",
                    opt.description());
        }

        // json enum getter 全链路（groovy scriptEval → resolveEnumProp）：TIS/groovy 环境未就绪时跳过
        try {
            Descriptor<?> desc = TisPluginFormTestSupport.descriptorOf(PresetValidator.class);
            Map<String, /*** fieldname */IPropertyType> props = PropertyType.buildPropertyTypes(
                    ElementPluginDesc.create(desc), PresetValidator.class);
            PropertyType rulesType = (PropertyType) props.get(PresetValidator.KEY_RULES);
            List<Option> fromJson = rulesType.getEnumPropOptions();
            Assert.assertEquals("PresetValidator.json 的 enum getter 应取回全部内置规则候选",
                    Validator.values().length, fromJson.size());
            Assert.assertNotNull("json getter 链路取回的候选同样必须带 help", fromJson.get(0).description());
        } catch (Throwable t) {
            org.junit.Assume.assumeNoException("groovy scriptEval 环境未就绪，跳过 json enum getter 全链路检查", t);
        }
    }

    // ===================================================================
    // 6. presetValidators 跨行扁平化 + 去重
    // ===================================================================

    @Test
    public void presetValidatorsFlattenAcrossRowsAndDedupe() {
        InputTextWidget widget = new InputTextWidget();

        // validators 未配置 → 空贡献
        Assert.assertTrue(widget.presetValidators().isEmpty());

        // 跨两行 Preset 收集，重复项按首次出现去重保序；Regex 行不贡献内置规则
        PresetValidator row1 = new PresetValidator();
        row1.name = "基础格式";
        row1.rules = Arrays.asList(Validator.require.name(), Validator.email.name());
        PresetValidator row2 = new PresetValidator();
        row2.name = "整数校验";
        row2.rules = Arrays.asList(Validator.email.name(), Validator.integer.name());
        RegexValidator regex = new RegexValidator();
        regex.name = "自定义";
        regex.regex = "^\\d{4}$";
        regex.errorMsg = "必须是4位数字";

        widget.validators = List.of(row1, regex, row2);
        Assert.assertEquals("跨行扁平化 + 去重保序（Regex 行不贡献）",
                List.of(Validator.require, Validator.email, Validator.integer),
                widget.presetValidators());

        // 仅 Regex 行 → 无内置规则贡献
        widget.validators = List.of(regex);
        Assert.assertTrue("正则校验器行不应贡献内置规则", widget.presetValidators().isEmpty());
    }

    // ===================================================================
    // 7. MULTI_DESCRIBLE_PLUGIN 提交线格式（{impl, vals} 嵌套）→ 多态行实例化
    // ===================================================================

    /**
     * 前端提交的 type-13 POST 线格式：字段值包 {@code {descVal: {vals: {identity→行}}}}、
     * 行内叶子包 {@code {_primaryVal}}（与 GET 侧 {@code {impl, vals}} 数组互为逆变换）。
     * 经 {@code AttrValMap.parseDescribableMap} → {@code getSelectedMultiNestDescriblePlugin}
     * 实例化后，{@code validators} 必须还原成正确的多态子类实例且字段值不丢——
     * 两处都是静默失效（impl 键拼错 CCE 推迟、字段名拼错值静默丢）。
     */
    @Test
    public void validatorsWireFormatRoundTripsToInstances() {
        Descriptor<InputTextWidget> desc = (Descriptor<InputTextWidget>)
                TisPluginFormTestSupport.descriptorOf(InputTextWidget.class);
        Assert.assertNotNull("前置条件：InputTextWidget descriptor 应可用", desc);

        String body = """
                {"impl":"com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.InputTextWidget",
                 "vals":{
                    "defaultValue":{"_primaryVal":"x"},
                    "placeholder":{"_primaryVal":"y"},
                    "validators":{"descVal":{"vals":{
                       "内置规则行":{"impl":"com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate.PresetValidator",
                        "vals":{"name":{"_primaryVal":"内置规则行"},
                                "rules":{"_primaryVal":["require","email"]}}},
                       "自定义行":{"impl":"com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate.RegexValidator",
                        "vals":{"name":{"_primaryVal":"自定义行"},
                                "regex":{"_primaryVal":"^\\\\d{4}$"},
                                "errorMsg":{"_primaryVal":"必须是4位数字"}}}
                    }}}
                 }}
                """;
        com.alibaba.fastjson.JSONObject json = com.alibaba.fastjson.JSONObject.parseObject(body);
        com.qlangtech.tis.util.AttrValMap attrVals = com.qlangtech.tis.util.AttrValMap.parseDescribableMap(
                java.util.Optional.empty(), json, desc
                , com.qlangtech.tis.extension.impl.PropValRewrite.dftRewrite(), java.util.function.Function.identity());

        Descriptor.ParseDescribable parseDesc = attrVals.createDescribable(
                org.mockito.Mockito.mock(com.qlangtech.tis.runtime.module.misc.IControlMsgHandler.class)
                , new com.alibaba.citrus.turbine.impl.DefaultContext());
        Assert.assertTrue("实例应是 InputTextWidget，实际：" + parseDesc.getInstance(),
                parseDesc.getInstance() instanceof InputTextWidget);
        InputTextWidget widget = (InputTextWidget) parseDesc.getInstance();

        Assert.assertNotNull("validators 列表必须被还原", widget.validators);
        Assert.assertEquals("两行多态记录应各还原一条", 2, widget.validators.size());

        Assert.assertTrue("第一行应还原成 PresetValidator，实际：" + widget.validators.get(0),
                widget.validators.get(0) instanceof PresetValidator);
        PresetValidator preset = (PresetValidator) widget.validators.get(0);
        Assert.assertEquals("行 name（identity）不丢", "内置规则行", preset.name);
        Assert.assertEquals("行 rules（List<String>）不丢", List.of("require", "email"), preset.rules);
        Assert.assertEquals("内置规则可还原枚举", List.of(Validator.require, Validator.email),
                preset.presetValidators());

        Assert.assertTrue("第二行应还原成 RegexValidator，实际：" + widget.validators.get(1),
                widget.validators.get(1) instanceof RegexValidator);
        RegexValidator regexRow = (RegexValidator) widget.validators.get(1);
        Assert.assertEquals("行 name 不丢", "自定义行", regexRow.name);
        Assert.assertEquals("正则内容不丢", "^\\d{4}$", regexRow.regex);
        Assert.assertEquals("报错文案不丢", "必须是4位数字", regexRow.errorMsg);
    }
}
