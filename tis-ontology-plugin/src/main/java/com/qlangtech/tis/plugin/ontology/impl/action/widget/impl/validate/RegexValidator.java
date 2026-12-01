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

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

/**
 * 自定义正则校验器：Java 正则表达式 + 校验出错提示文案（均必填）。
 *
 * <p>校验脚本由宿主控件（如 {@code InputTextWidget}）的 {@code generateParamVaildateScript}
 * 生成：{@code String.matches} 全串匹配，空值跳过（blank 的合法性交给
 * {@code @FormField.validate} 的 require 决定），多个本类实例合并进同一个
 * {@code validate<ParamId>} 方法逐条守卫。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class RegexValidator extends UserInputWidgetTypeValidator {

    public static final String KEY_REGEX = "regex";
    public static final String KEY_ERROR_MSG = "errorMsg";

    /**
     * Java 正则，全串匹配（{@code String.matches} 语义）。为空的内容不参与本校验。
     */
    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String regex;

    /**
     * 校验不过时展示给最终表单填写者的错误提示。
     */
    @FormField(ordinal = 1, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String errorMsg;

    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> result = Lists.newArrayList();
        if (StringUtils.isNotBlank(this.regex)) {
            result.add(new UDFDesc(KEY_REGEX, this.regex));
        }
        if (StringUtils.isNotBlank(this.errorMsg)) {
            result.add(new UDFDesc(KEY_ERROR_MSG, this.errorMsg));
        }
        return result;
    }

    @TISExtension
    public static class DftDescriptor extends BasicValidatorDescriptor {

        @Override
        public String getDisplayName() {
            return "Regex_Validator";
        }

        @Override
        public String shortComment() {
            return "自定义正则";
        }
    }
}
