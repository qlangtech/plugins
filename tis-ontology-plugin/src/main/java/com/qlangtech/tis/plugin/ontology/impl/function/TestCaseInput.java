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

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyFunction;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 测试用例中的一行参数输入值，供 {@code MULTI_DESCRIBLE_PLUGIN} 子表单渲染。
 *
 * <p>替代原先 {@link FunctionBody#testCases} 里手写 {@code inputs} JSON 对象的做法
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
     * <p>值域由 enumable 候选约束（见 {@link DftDescriptor}）：候选 =
     * 上一步 {@code FunctionParamsSpec.inputParameters} 声明的形参，只能从形参里勾选
     * —— 结构上不可能出现形参之外的值。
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

        /**
         * 候选请求（get_desc / generate_target_instance）body 里携带多步骤向导已完成
         * 步骤快照的键，与步骤推进 POST 同名同构（{@code [index1, item1, ...]}）。
         */
        public static final String KEY_STEP_SAVED_PLUGIN = "stepSavedPlugin";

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
            // paramName/value 两列平铺表格：勾选候选行可直接对齐形参名与测试值
            return ViewStyle.Table;
        }

        /**
         * Table 视图列配置：Table 视图强制至少一列 {@code clickable}（点击打开行编辑对话框，
         * 见基类 {@code getExtractProps} 校验）；不用 {@code literiaDescCol()}
         * （{@link TestCaseInput} 未实现 {@code PluginLiteria}）。
         */
        @Override
        public List<ColConfig> colsConfig() {
            return Lists.newArrayList( //
                    new ColConfig("paramName", 40).setClickable() //
                    , new ColConfig("value", 60));
        }

        @Override
        public EnumableSetCfg getEnumableSetCfg() {
            // depth 0 = 候选请求的宿主就是直接宿主（testCase 行本身）：
            // 勾选态从它的 inputs 既有行推导；候选数据则来自随请求捎带的
            // stepSavedPlugin（见 getEnumableCandidateSet），与宿主实例无关
            return new EnumableSetCfg(true, 0);
        }

        /**
         * 候选 = 上一步 {@code FunctionParamsSpec.inputParameters} 声明的形参列表。
         *
         * <p><b>为什么候选不从宿主链取</b>：本字段嵌在第 3 步（{@link FunctionBody}）的
         * 表单里，而形参声明在第 2 步——多步骤向导把前几步数据保存在前端，只有步骤推进
         * 请求会通过 body 的 {@code stepSavedPlugin} 键上送；enumable 候选请求是独立 AJAX，
         * 服务端 ThreadLocal / 宿主链里都没有前几步实例。前端已随候选请求捎带同一份
         * 步骤快照（{@code MultiStepsFormStateService}），这里优先从请求体解析。
         *
         * <p>兜底链（覆盖不在向导里的场景）：ThreadLocal 已发布实例 → 已落盘函数。
         * 全链渲染期降级：取不到形参就给空候选，绝不让表单打不开。
         */
        @Override
        protected List<Pair<Option, IPluginStore.MultiDescribleElement>> getEnumableCandidateSet(
                ParseDescribable<?> describable, JSONObject postContent) {
            try {
                Set<String> selected = Collections.emptySet();
                if (describable.getInstance() instanceof FunctionTestCase testCase
                        && testCase.inputs != null) {
                    selected = testCase.inputs.stream()
                            .map(TestCaseInput::identityValue)
                            .filter(StringUtils::isNotEmpty)
                            .collect(Collectors.toSet());
                }

                List<FunctionInputParameter> declaredParams = resolveDeclaredParams(postContent);
                return collectCandidates(declaredParams, selected);
            } catch (Throwable t) {
                // 渲染期降级：取不到形参列表不能让整张表单打不开
                return Collections.emptyList();
            }
        }

        /**
         * 形参声明列表的三级来源，按可靠性从高到低：
         * <ol>
         * <li>候选请求 body 捎带的 {@code stepSavedPlugin}（多步骤向导中途，主通道）；</li>
         * <li>ThreadLocal 里已发布的 {@code FunctionParamsSpec} 实例（与候选同请求发布
         * 的流程，零成本）；</li>
         * <li>已落盘函数（函数详情页编辑场景）。</li>
         * </ol>
         */
        private List<FunctionInputParameter> resolveDeclaredParams(JSONObject postContent) {
            // 1. 请求体捎带的步骤快照
            if (postContent != null) {
                JSONArray stepSavedPlugin = postContent.getJSONArray(KEY_STEP_SAVED_PLUGIN);
                if (stepSavedPlugin != null && !stepSavedPlugin.isEmpty()) {
                    IPluginContext pluginContext = IPluginContext.getThreadLocalInstance();
                    OneStepOfMultiSteps[] steps = OneStepOfMultiSteps.parseStepsPlugin(
                            (IControlMsgHandler) pluginContext, pluginContext.getContext(),
                            OneStepOfMultiSteps.indexStepPlugins(stepSavedPlugin));
                    for (OneStepOfMultiSteps step : steps) {
                        if (step instanceof FunctionParamsSpec paramsSpec) {
                            return paramsSpec.inputParameters;
                        }
                    }
                }
            }

            // 2. ThreadLocal 已发布实例
            FunctionParamsSpec published =
                    OneStepOfMultiSteps.getPreviousStepInstance(FunctionParamsSpec.class, false);
            if (published != null) {
                return published.inputParameters;
            }

            // 3. 已落盘函数（详情页编辑）
            OntologyPluginMeta pluginMeta = OntologyPluginMeta.createPluginMeta();
            if (StringUtils.isNotEmpty(pluginMeta.getPluginIdVal())) {
                OntologyFunction function = Ontology.loadFunctionDetail(
                        pluginMeta.getDomain(), pluginMeta.getPluginIdVal());
                if (function instanceof DefaultOntologyFunction defaultFunc) {
                    return defaultFunc.getInputParameters();
                }
            }
            return null;
        }

        /**
         * 形参声明 → 勾选候选行（纯函数，供单测直测）。
         *
         * <p>Option.value 必须与 identityValue() 逐字一致：generate_target_instance
         * 按勾选的 Option.value 回查元素 identity，错一个字符就是静默加不进列表。
         */
        static List<Pair<Option, IPluginStore.MultiDescribleElement>> collectCandidates(
                List<FunctionInputParameter> declaredParams, Set<String> selected) {
            List<Pair<Option, IPluginStore.MultiDescribleElement>> candidates = Lists.newArrayList();
            if (declaredParams == null) {
                return candidates;
            }
            for (FunctionInputParameter param : declaredParams) {
                if (param == null || StringUtils.isEmpty(param.name)) {
                    continue;
                }
                candidates.add(Pair.of(
                        new Option(param.name, param.name).setChecked(selected.contains(param.name)),
                        newInstance(param.name)));
            }
            return candidates;
        }

        private static TestCaseInput newInstance(String paramName) {
            TestCaseInput row = new TestCaseInput();
            row.paramName = paramName;
            return row;
        }
    }
}
