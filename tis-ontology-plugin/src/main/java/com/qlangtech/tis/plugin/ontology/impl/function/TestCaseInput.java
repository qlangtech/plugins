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

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

/**
 * 测试用例中的一行参数输入值，供 {@code MULTI_DESCRIBLE_PLUGIN} 子表单渲染。
 *
 * <p>替代原先 {@link FunctionImplementation#testCases} 里手写 {@code inputs} JSON 对象的做法
 * （违反工程 CLAUDE.md 原则一）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 * @see FunctionTestCase
 */
public class TestCaseInput implements Describable<TestCaseInput>,
        IPluginStore.MultiDescribleElement {

    /**
     * 对应 {@link FunctionInputParameter#name} 中定义的参数名。
     *
     * <p>注意：受 type-13 嵌套层级限制，这里无法与宿主步骤的 inputParameters 级联出下拉候选，
     * 只能自由填写，运行时按名匹配。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String paramName;

    /**
     * 传入参数的测试值（字符串形态，运行时按参数声明的数据类型转换）。
     */
    @FormField(ordinal = 1, type = FormFieldType.INPUTTEXT)
    public String value;

    @Override
    public String identityValue() {
        return this.paramName;
    }

    @TISExtension
    public static class DftDescriptor extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<TestCaseInput> {

        @Override
        public String getDisplayName() {
            return "TestCaseInput";
        }

        @Override
        public String shortComment() {
            return "用例的输入值";
        }

        @Override
        public ViewStyle viewStyle() {
            // 只有两个字段且 value 可能是较长文本，List 视图更合适
            return ViewStyle.List;
        }
    }
}
