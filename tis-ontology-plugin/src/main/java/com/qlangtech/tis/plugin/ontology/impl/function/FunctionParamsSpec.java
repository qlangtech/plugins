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
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.util.IPluginContext;

import java.util.List;
import java.util.Optional;

/**
 * Function Step 2: 参数规格（原 FunctionImplementation，实现代码与测试用例已拆至
 * {@link FunctionBody}）
 * <p>
 * 定义 Function 的签名：输入参数、返回类型
 *
 * <p>原先 {@code inputParameters} 让用户手写 JSON 数组字符串
 * （违反工程 CLAUDE.md 原则一），已改造为 {@code MULTI_DESCRIBLE_PLUGIN} 结构化子表单；
 * {@code returnType} 从自由字符串收敛为 {@link OntologyType} 枚举（与参数 dataType 同一类型体系）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/6
 */
public class FunctionParamsSpec extends OneStepOfMultiSteps {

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

    @Override
    public void processPreSaved(IPluginContext pluginContext, Context currentCtx,
                                OneStepOfMultiSteps[] preSavedStepPlugins) {
        // 保存当前步骤数据到上下文
        currentCtx.put(FunctionParamsSpec.class.getName(), this);
        super.processPreSaved(pluginContext, currentCtx, preSavedStepPlugins);
    }

    @TISExtension
    public static class Desc extends OneStepOfMultiSteps.BasicDesc {

        @Override
        public String getStepDescription() {
            return "ParamsSpec";
        }

        @Override
        public Step getStep() {
            return Step.Step2;
        }

        @Override
        public Optional<BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            return Optional.of(new FunctionBody.Desc());
        }
    }
}
