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

package com.qlangtech.tis.plugin.ontology.impl.function;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.OntologyType;

import java.util.List;

/**
 * Function 的输入参数定义行，供 {@code MULTI_DESCRIBLE_PLUGIN} 子表单渲染。
 *
 * <p>替代原先 {@link FunctionImplementation#inputParameters} 让用户手写 JSON 数组字符串的做法
 * （违反工程 CLAUDE.md 原则一）。
 *
 * <p>parameterName 使用 {@code identity_strict} 约束（不允许连字符、不以数字开头），
 * 保证参数名可直接用作生成 Groovy 代码中的变量名。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 * @see FunctionImplementation
 */
public class FunctionInputParameter implements Describable<FunctionInputParameter>,
        IPluginStore.MultiDescribleElement {

    /**
     * 参数唯一标识。也是本行的记录键，后续函数实现代码中以该名引用参数值。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require, Validator.identity_strict})
    public String name;

    /**
     * 参数数据类型，与返回类型统一使用 {@link OntologyType} 体系。
     */
    @FormField(ordinal = 1, type = FormFieldType.ENUM, validate = {Validator.require})
    public OntologyType dataType;

    @Override
    public String identityValue() {
        return this.name;
    }

    @TISExtension
    public static class DftDescriptor extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<FunctionInputParameter> {

        @Override
        public String getDisplayName() {
            return "InputParameter";
        }

        @Override
        public String shortComment() {
            return "函数的输入参数";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // Table 视图要求至少有一列被标记为 clickable，否则 getExtractProps 抛异常
            return Lists.newArrayList( //
                    new ColConfig("name", 40).setClickable() //
                    , new ColConfig("dataType", 30));
        }

        @Override
        public int maxHeight() {
            return 300;
        }
    }
}
