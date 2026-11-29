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
import com.qlangtech.tis.plugin.MemorySize;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameterConfig;
import com.qlangtech.tis.plugin.ontology.impl.action.ValidateScriptBuffer;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.UserInputWidgetType;

import java.util.List;

/**
 * 文件上传控件。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/10/15
 */
public class FileWidget extends UserInputWidgetType {

    /**
     * 单个文件大小上限；留空表示不限制。
     */
    @FormField(ordinal = 0, type = FormFieldType.MEMORY_SIZE_OF_BYTE, validate = {})
    public MemorySize maxSize;

//    @FormField(ordinal = 1, type = FormFieldType.ENUM, validate = {})
//    public Boolean multiple = false;

    @Override
    public FormFieldType getFormFieldType() {
        return FormFieldType.FILE;
    }

    @Override
    public Object getDefaultValue() {
        return null;
    }

    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> literia = Lists.newArrayList();
        if (this.maxSize != null) {
            literia.add(new UDFDesc("maxSize", this.maxSize.toHumanReadableString()));
        }
        return literia;
    }

    /**
     * 无运行时取值约束：{@link #maxSize} 限制的是上传文件本身的体积，提交串只是文件引用，
     * 校验期无法据此推断文件大小，故不生成校验方法。
     */
    @Override
    public void generateParamVaildateScript(ValidateScriptBuffer pluginGroovySource, ActionParameterConfig paramConfig) {
    }

    @Override
    protected void appendExtraPropsJson(JSONObject fieldJson) {
    }

    @TISExtension
    public static class DftDescriptor extends BasicDescriptor {

        @Override
        public FormFieldType getFormFieldType() {
            return FormFieldType.FILE;
        }

        @Override
        public String getDisplayName() {
            return "File";
        }
    }
}
