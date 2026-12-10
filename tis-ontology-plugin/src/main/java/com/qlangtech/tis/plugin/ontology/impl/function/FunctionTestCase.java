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
import com.qlangtech.tis.plugin.MultiDescribleElementLiteria;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;

import java.util.List;

/**
 * Function 的测试用例行，供 {@code MULTI_DESCRIBLE_PLUGIN} 子表单渲染。
 *
 * <p>替代原先 {@link FunctionImplementation#testCases} 让用户手写 JSON 数组字符串的做法
 * （违反工程 CLAUDE.md 原则一）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 * @see FunctionImplementation
 * @see TestCaseInput
 */
public class FunctionTestCase implements Describable<FunctionTestCase>,
        IPluginStore.MultiDescribleElement, MultiDescribleElementLiteria {

    /**
     * 用例唯一标识，也是本行的记录键。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require, Validator.identity_strict})
    public String name;

    /**
     * 该用例的一组参数输入值（嵌套 type-13 子表单）。
     */
    @FormField(ordinal = 1, desClazz = TestCaseInput.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<TestCaseInput> inputs;

    @Override
    public String identityValue() {
        return this.name;
    }

    @Override
    public List<UDFDesc> getLiteria() {
        // 表格 literia 描述列的快照来源：给出输入值组数摘要
        int inputCount = (this.inputs == null) ? 0 : this.inputs.size();
        return Lists.newArrayList(new UDFDesc("inputs", inputCount + " 组输入值"));
    }

    @TISExtension
    public static class DftDescriptor extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<FunctionTestCase> {

        @Override
        public String getDisplayName() {
            return "TestCase";
        }

        @Override
        public String shortComment() {
            return "函数的测试用例";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // Table 视图要求至少有一列被标记为 clickable，否则 getExtractProps 抛异常；
            // literiaDescCol() 是虚拟列，要求元素类实现 MultiDescribleElementLiteria，否则同样抛异常
            return Lists.newArrayList( //
                    new ColConfig("name", 40).setClickable() //
                    , ColConfig.literiaDescCol());
        }

        @Override
        public int maxHeight() {
            return 200;
        }
    }
}
