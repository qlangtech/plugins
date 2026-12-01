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

package com.qlangtech.tis.plugin.ontology.impl.action.widget.impl;

import com.alibaba.fastjson.JSONObject;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameterConfig;
import com.qlangtech.tis.plugin.ontology.impl.action.ValidateScriptBuffer;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.UserInputWidgetType;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate.PresetValidator;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate.RegexValidator;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate.UserInputWidgetTypeValidator;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static com.qlangtech.tis.extension.util.PluginExtraProps.KEY_PLACEHOLDER_PROP;

/**
 * 单行文本控件。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/10/15
 */
public class InputTextWidget extends UserInputWidgetType {

    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {})
    public String defaultValue;

    @FormField(ordinal = 1, type = FormFieldType.INPUTTEXT, validate = {})
    public String placeholder;

    /**
     * 校验规则（多态子表单）：「预设校验器」（多选内置规则，拼
     * {@code @FormField.validate} 注解）与「自定义正则校验器」（生成校验脚本）各占一行。
     * 可选配置——不配则本控件无任何取值约束。
     */
    @FormField(ordinal = 2, desClazz = UserInputWidgetTypeValidator.class,
            type = FormFieldType.MULTI_DESCRIBLE_PLUGIN, validate = {})
    public List<UserInputWidgetTypeValidator> validators;

    @Override
    public FormFieldType getFormFieldType() {
        return FormFieldType.INPUTTEXT;
    }

    @Override
    public Object getDefaultValue() {
        return defaultValue;
    }

    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> literia = Lists.newArrayList();
        if (StringUtils.isNotEmpty(this.defaultValue)) {
            literia.add(new UDFDesc("dftVal", this.defaultValue));
        }
        if (StringUtils.isNotEmpty(this.placeholder)) {
            literia.add(new UDFDesc("placeholder", this.placeholder));
        }
        if (CollectionUtils.isNotEmpty(validators)) {
            List<UDFDesc> vs = Lists.newArrayList();
            for (UserInputWidgetTypeValidator validator : validators) {
                vs.addAll(validator.getLiteria());
            }
            literia.add(new UDFDesc("validator", vs));
        }
        return literia;
    }

    /**
     * 校验规则分两路生效，本方法只负责「自定义正则」这一路：
     * <ul>
     *   <li>{@link PresetValidator} 选中项经 {@link #presetValidators()} 由
     *       {@code ActionFormDescriptorBuilder} 拼进 {@code @FormField.validate} 注解属性，
     *       内核 {@code PropertyType#getValidator} 服务端合并执行，<b>不产生脚本</b>；</li>
     *   <li>{@link RegexValidator} 在这里生成校验守卫——多个实例必须合并进<b>同一个</b>
     *       {@code validate<ParamId>} 方法（方法名按参数名唯一，重复定义会让生成的
     *       groovy 直接编译失败），逐条守卫、先中先断。</li>
     * </ul>
     * 无自定义正则时不生成校验方法（{@code defaultValue} 是预填值、{@code placeholder}
     * 是引导文案，本身不构成取值合法性边界）。
     */
    @Override
    public void generateParamVaildateScript(ValidateScriptBuffer pluginGroovySource, ActionParameterConfig paramConfig) {
        List<RegexValidator> regexRules = (this.validators == null) ? List.of()
                : this.validators.stream()
                .filter((v) -> v instanceof RegexValidator)
                .map((v) -> (RegexValidator) v)
                .filter((r) -> StringUtils.isNotBlank(r.regex))
                .toList();
        if (regexRules.isEmpty()) {
            return;
        }
        pluginGroovySource.validateMethod(paramConfig.requireFieldName(), (script) -> {
            for (RegexValidator rule : regexRules) {
                script.rejectIfNotMatches(rule.regex,
                        StringUtils.defaultIfBlank(rule.errorMsg, "输入内容不符合校验规则"));
            }
            script.startLine("return true");
        });
    }

    /**
     * 跨多条 {@link PresetValidator} 行扁平化收集选中的内置规则，按勾选序去重保序。
     */
    @Override
    public List<Validator> presetValidators() {
        if (this.validators == null) {
            return Collections.emptyList();
        }
        Set<Validator> result = new LinkedHashSet<>();
        for (UserInputWidgetTypeValidator v : this.validators) {
            if (v instanceof PresetValidator preset) {
                result.addAll(preset.presetValidators());
            }
        }
        return List.copyOf(result);
    }

    @Override
    protected void appendExtraPropsJson(JSONObject fieldJson) {

        if (StringUtils.isNotEmpty(placeholder)) {
            fieldJson.put(KEY_PLACEHOLDER_PROP, this.placeholder);
        }
    }

    @TISExtension
    public static class DftDescriptor extends BasicDescriptor {

        @Override
        public FormFieldType getFormFieldType() {
            return FormFieldType.INPUTTEXT;
        }

        @Override
        public String getDisplayName() {
            return "Input_Text";
        }
    }
}
