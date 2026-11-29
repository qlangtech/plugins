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
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameterConfig;
import com.qlangtech.tis.plugin.ontology.impl.action.ValidateScriptBuffer;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.UserInputWidgetType;

import java.time.Duration;

import java.util.List;

/**
 * 时长控件（分钟）。用户填的是分钟数，落盘时由 {@link FormFieldType#DURATION_OF_MINUTE}
 * 的输入处理器换算成 {@link Duration}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/10/15
 */
public class DurationOfMinuteWidget extends UserInputWidgetType {

    @FormField(ordinal = 0, type = FormFieldType.DURATION_OF_MINUTE, validate = {})
    public Duration defaultValue;

    @FormField(ordinal = 1, type = FormFieldType.DURATION_OF_MINUTE, validate = {})
    public Duration min;

    @FormField(ordinal = 2, type = FormFieldType.DURATION_OF_MINUTE, validate = {})
    public Duration max;

    @Override
    public FormFieldType getFormFieldType() {
        return FormFieldType.DURATION_OF_MINUTE;
    }

    @Override
    public Object getDefaultValue() {
        return defaultValue == null ? null : defaultValue.toMinutes();
    }

    @Override
    public List<UDFDesc> getLiteria() {
        // 单位写进值里（如 "30min"）：三个 Duration 控件的 key 相同（dftVal/min/max），
        // tuples 视图按 key 对齐渲染，不带单位会与其他时长控件的量级混淆
        List<UDFDesc> literia = Lists.newArrayList();
        if (this.defaultValue != null) {
            literia.add(new UDFDesc("dftVal", this.defaultValue.toMinutes() + "min"));
        }
        if (this.min != null) {
            literia.add(new UDFDesc("min", this.min.toMinutes() + "min"));
        }
        if (this.max != null) {
            literia.add(new UDFDesc("max", this.max.toMinutes() + "min"));
        }
        return literia;
    }

    /**
     * 生成时长校验：提交值是纯数字串（单位不在值里，见 {@code FormFieldType} 的
     * DurationValProcessor），按本控件的分钟单位比对 {@link #min}~{@link #max}。
     *
     * <p>DURATION_OF_MINUTE 字段类型没有自带追加校验器（不同于 INT_NUMBER），格式守卫
     * 是唯一一道拦截，非法串若放行会在落盘绑定 Duration 时才炸。
     */
    @Override
    public void generateParamVaildateScript(ValidateScriptBuffer pluginGroovySource, ActionParameterConfig paramConfig) {
        if (this.min == null && this.max == null) {
            // 上下界都没配置，无需生成校验方法
            return;
        }
        pluginGroovySource.validateMethod(paramConfig.requireFieldName(), (script) -> {
            script.addFieldErrorIf("!value.isLong()", "必须是整型数字");
            script.startLine("long v = value.toLong()");
            if (this.min != null) {
                script.addFieldErrorIf("v < " + this.min.toMinutes(), "不能小于" + this.min.toMinutes() + "分钟");
            }
            if (this.max != null) {
                script.addFieldErrorIf("v > " + this.max.toMinutes(), "不能大于" + this.max.toMinutes() + "分钟");
            }
            script.startLine("return true");
        });
    }

    @Override
    protected void appendExtraPropsJson(JSONObject fieldJson) {
    }

    @TISExtension
    public static class DftDescriptor extends BasicDescriptor {

        @Override
        public FormFieldType getFormFieldType() {
            return FormFieldType.DURATION_OF_MINUTE;
        }

        @Override
        public String getDisplayName() {
            return "Duration_Of_Minute";
        }
    }
}
