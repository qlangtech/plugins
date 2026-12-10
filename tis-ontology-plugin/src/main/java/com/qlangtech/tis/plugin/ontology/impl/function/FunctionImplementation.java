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

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.TextAreaContentMode;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Optional;

/**
 * Function Step 2: 实现配置
 * <p>
 * 定义 Function 的实现细节：输入参数、返回类型、实现代码、测试用例
 *
 * <p>原先 {@code inputParameters} / {@code testCases} 让用户手写 JSON 数组字符串
 * （违反工程 CLAUDE.md 原则一），已改造为 {@code MULTI_DESCRIBLE_PLUGIN} 结构化子表单；
 * {@code returnType} 从自由字符串收敛为 {@link OntologyType} 枚举（与参数 dataType 同一类型体系）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/6
 */
public class FunctionImplementation extends OneStepOfMultiSteps {

    public static final String KEY_IMPLEMENTATION = "implementation";

    /**
     * 输入参数列表，无参函数可留空。
     */
    @FormField(ordinal = 0, desClazz = FunctionInputParameter.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<FunctionInputParameter> inputParameters;

    /**
     * 返回类型，默认 {@link OntologyType#STRING}。
     */
    @FormField(ordinal = 1, type = FormFieldType.ENUM, validate = {Validator.require})
    public OntologyType returnType = OntologyType.STRING;

    @FormField(ordinal = 2, type = FormFieldType.TEXTAREA, validate = {Validator.require})
    public String implementation;

    /**
     * 测试用例列表，可选。
     */
    @FormField(ordinal = 3, desClazz = FunctionTestCase.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<FunctionTestCase> testCases;

    @Override
    public void processPreSaved(IPluginContext pluginContext, Context currentCtx,
                                OneStepOfMultiSteps[] preSavedStepPlugins) {
        // 保存当前步骤数据到上下文
        currentCtx.put(FunctionImplementation.class.getName(), this);
        super.processPreSaved(pluginContext, currentCtx, preSavedStepPlugins);
    }

    @TISExtension
    public static class Desc extends OneStepOfMultiSteps.BasicDesc {

        public Desc() {
            super();

            // implementation 字段是 Groovy 代码编辑器：extra-props 下发 mode=text/x-groovy，
            // 前端 tis-codemirror 据此启用语法高亮
            PluginExtraProps.Props contentProp = this.fieldExtraDescs.getProp(KEY_IMPLEMENTATION);
            TextAreaContentMode.Groovy.setStyle(contentProp.getProps(), 20);
        }

        @Override
        public String getStepDescription() {
            return "Implementation";
        }

        @Override
        public Step getStep() {
            return Step.Step2;
        }

        @Override
        public Optional<BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            // 这是最后一步
            return Optional.empty();
        }

        @Override
        public boolean isFinalStep() {
            return true;
        }

        /**
         * 验证 implementation 字段
         */
        public boolean validateImplementation(IFieldErrorHandler msgHandler, Context context,
                                              String fieldName, String value) {
            if (StringUtils.isEmpty(value)) {
                msgHandler.addFieldError(context, fieldName, "函数实现代码不能为空");
                return false;
            }

            // 可以添加基本的 Groovy 语法检查
            // 暂时只检查是否为空

            return true;
        }
    }
}
