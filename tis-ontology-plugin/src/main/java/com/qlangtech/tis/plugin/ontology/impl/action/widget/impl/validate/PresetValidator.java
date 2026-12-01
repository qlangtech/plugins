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

package com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate;

import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

/**
 * 预设校验器：从 {@link Validator} 内置规则中<b>多选</b>若干项。
 *
 * <p>选中项由 {@code ActionFormDescriptorBuilder} 拼进生成 groovy 的
 * {@code @FormField(validate=[...])} 注解属性，内核 {@code PropertyType#getValidator}
 * 在服务端合并执行——<b>不生成任何校验脚本</b>。
 *
 * <p>{@code rules} 必须是 {@code List<String>}（存枚举常量名）而非 {@code List<Validator>}：
 * 内核 {@code PropertyType} 为 {@code List.class} 注册的转换器硬编码
 * {@code array.toJavaList(String.class)}，声明成枚举泛型会堆污染并在迭代时 CCE。
 * 还原走 {@link Validator#parse(String)}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class PresetValidator extends UserInputWidgetTypeValidator {

    public static final String KEY_RULES = "rules";

    /**
     * 勾选的内置规则常量名。多选下拉的候选项由 {@code PresetValidator.json} 的
     * {@code enum} 静态 getter（{@code Validator.getValidatorOptions()}）供给，
     * 每项 help 即 {@code Validator#shortComment()}。
     */
    @FormField(ordinal = 0, type = FormFieldType.ENUM, validate = {Validator.require})
    public List<String> rules;

    @Override
    public List<Validator> presetValidators() {
        if (this.rules == null) {
            return List.of();
        }
        return this.rules.stream()
                .filter(StringUtils::isNotBlank)
                .map(Validator::parse)
                .distinct()
                .toList();
    }

    @Override
    public List<UDFDesc> getLiteria() {
        if (this.rules == null || this.rules.isEmpty()) {
            return List.of();
        }
        return List.of(new UDFDesc(KEY_RULES, String.join("、", this.rules)));
    }

    @TISExtension
    public static class DftDescriptor extends BasicValidatorDescriptor {

        @Override
        public String getDisplayName() {
            return "Preset_Validator";
        }

        @Override
        public String shortComment() {
            return "内置规则";
        }
    }
}
