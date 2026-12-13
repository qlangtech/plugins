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

import com.qlangtech.tis.extension.MultiStepsSupportHostDescriptor;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.ontology.IOntologyFunctionInvoker;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyFunction;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.util.IPluginContext;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 默认的 Ontology Function 实现
 *
 * 定义计算和查询逻辑，包括：
 * - Query Functions（只读查询）
 * - Ontology Edit Functions（写入操作）
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/6
 * @see FunctionMetadata
 * @see FunctionParamsSpec
 * @see FunctionBody
 */
public class DefaultOntologyFunction extends OntologyFunction {

    @Override
    public String identityValue() {
        // 从第一步获取名称作为标识
        return getName();
    }

    @Override
    public void manipuldateProcess(IPluginContext pluginContext,
                                   com.qlangtech.tis.util.UploadPluginMeta pluginMeta,
                                   java.util.Optional<com.alibaba.citrus.turbine.Context> context) {
        // 可以在这里添加自定义持久化逻辑
        // 例如：验证函数代码语法、编译检查等
    }

    /**
     * 获取第一步（Metadata）
     */
    private FunctionMetadata getMetadata() {
        return (FunctionMetadata) getMultiStepsSavedItems()[0];
    }

    /**
     * 获取第二步（ParamsSpec：形参 + 返回类型）
     */
    private FunctionParamsSpec getParamsSpec() {
        return (FunctionParamsSpec) getMultiStepsSavedItems()[1];
    }

    /**
     * 获取第三步（Body：实现代码 + 测试用例）
     */
    private FunctionBody getBody() {
        return (FunctionBody) getMultiStepsSavedItems()[2];
    }

    @Override
    public String getName() {
        return getMetadata().name;
    }

    @Override
    public String getDisplayName() {
        return getMetadata().displayName;
    }

    @Override
    public String getDescription() {
        return getMetadata().description;
    }

    /**
     * 获取编程语言
     */
    public FunctionLanguage getLanguage() {
        return getMetadata().language;
    }

    /**
     * 获取函数类型
     */
    public FunctionType getFunctionType() {
        return getMetadata().functionType;
    }

    /**
     * 获取输入参数定义列表
     */
    public List<FunctionInputParameter> getInputParameters() {
        return getParamsSpec().inputParameters;
    }

    /**
     * 获取返回类型
     */
    public OntologyType getReturnType() {
        return getParamsSpec().returnType;
    }

    /**
     * 获取函数实现代码（Groovy）
     */
    public String getImplementationCode() {
        return getBody().implementation;
    }

    /**
     * 获取测试用例列表（可选）
     */
    public List<FunctionTestCase> getTestCases() {
        return getBody().testCases;
    }

    /**
     * 运行时执行函数。
     *
     * <p><b>执行机制</b>：用户输入的实现代码（{@link #getImplementationCode()}）是动态编译
     * 出的 Groovy 类中 {@code invoke(Map<String, Object> params)} 方法的<b>方法体</b>（该类
     * 继承 {@link AdapterOntologyFunctionInvoker}）。编译产物缓存在持有实现代码的
     * {@link FunctionBody} 步骤实例上（见 {@code FunctionBody#getInvoker}），运行期执行与
     * 向导保存前的测试用例实测共用同一份缓存；函数更新（plugin store 换新实例，或实现代码
     * 变更）时旧编译实例销毁并重编译。
     *
     * <p><b>函数体编写契约</b>：
     * <ul>
     * <li>形参经 {@code params} map 访问：{@code params.形参名} 或 {@code params['形参名']}；
     *     未绑定的形参取值为 {@code null}（map 缺键语义，不会抛 MissingPropertyException）。</li>
     * <li>方法体<b>尾表达式的值</b>即返回值（{@code return} 与尾表达式皆可）。</li>
     * <li>方法体内不能出现 {@code import} 语句（Groovy 语法限制，import 只能在类级别声明），
     *     引用外部类请用全限定名，如 {@code java.time.LocalDate.now()}。</li>
     * <li>方法体内可用 {@code getWorkshop()} 访问当前 workshop module。</li>
     * </ul>
     *
     * <p>超时/异步等执行策略由调用方负责（契约见 {@link IOntologyFunctionInvoker}）。
     */
    @Override
    public Object invoke(Map<String, Object> params) {
        return getBody().getInvoker().invoke(params != null ? params : Collections.emptyMap());
    }

    @Override
    public java.util.List<com.qlangtech.tis.plugin.datax.transformer.UDFDesc> getLiteria() {
        java.util.List<com.qlangtech.tis.plugin.datax.transformer.UDFDesc> literia =
            com.google.common.collect.Lists.newArrayList();

        literia.add(new com.qlangtech.tis.plugin.datax.transformer.UDFDesc("Name", getName()));
        literia.add(new com.qlangtech.tis.plugin.datax.transformer.UDFDesc("Display Name", getDisplayName()));
        literia.add(new com.qlangtech.tis.plugin.datax.transformer.UDFDesc("Language", getLanguage().name()));
        literia.add(new com.qlangtech.tis.plugin.datax.transformer.UDFDesc("Function Type", getFunctionType().name()));
        literia.add(new com.qlangtech.tis.plugin.datax.transformer.UDFDesc("Return Type", getReturnType().getLiteria()));

        return literia;
    }

    @TISExtension
    public static class DefaultDesc extends Ontology.BasicDesc
            implements MultiStepsSupportHostDescriptor<OntologyFunction> {

        /**
         * 创建入口显示名，供 {@code Ontology#createOntologyEntryCreator} 的调用方以常量显式指定
         * （与 {@code DefaultOntologyValueType.DefaultDesc#KEY_DISPLAY_NAME_VALUE_TYPE} 同一口径）。
         */
        public static final String KEY_DISPLAY_NAME_FUNCTION = "Function";

        @Override
        public Class<OntologyFunction> getHostClass() {
            return OntologyFunction.class;
        }

        @Override
        public List<OneStepOfMultiSteps.BasicDesc> getStepDescriptionList() {
            return List.of(
                new FunctionMetadata.Desc(),
                new FunctionParamsSpec.Desc(),
                new FunctionBody.Desc()
            );
        }

        @Override
        public void appendExternalProps(com.alibaba.fastjson.JSONObject multiStepsCfg) {
            // 可以在这里添加额外的配置信息到前端
        }

        @Override
        public OntologyEnum getOntologyType() {
            return OntologyEnum.Function;
        }

        @Override
        public String getDisplayName() {
            return KEY_DISPLAY_NAME_FUNCTION;
        }

        @Override
        public String shortComment() {
            return "定义本体函数，用于计算和查询逻辑";
        }
    }
}
