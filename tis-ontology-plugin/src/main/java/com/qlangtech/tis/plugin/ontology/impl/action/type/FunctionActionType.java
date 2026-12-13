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

package com.qlangtech.tis.plugin.ontology.impl.action.type;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyFunction;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.FunctionBackedRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.OntologyActionRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.RuleGroup;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.RuleType;
import com.qlangtech.tis.plugin.ontology.impl.function.DefaultOntologyFunction;
import com.qlangtech.tis.plugin.ontology.impl.function.FunctionInputParameter;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Function Action Type - 函数操作
 * <p>
 * 对应 Ontology Function 操作：
 * - FUNCTION_BACKED: 通过自定义函数执行复杂业务逻辑
 * <p>
 * 约束：FunctionActionType 不能与其他 Ontology rules（Object/Link/Interface）共存
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/7
 */
public class FunctionActionType extends ActionType {

    /** 本类别唯一规则字段名（{@code PropertyMappingConfig} 候选白名单等处引用） */
    public static final String KEY_FUNCTION_RULE = "functionRule";

    /**
     * 同步执行超时兜底（秒）。{@code FunctionBackedRule#timeoutSeconds} 有配置默认值 60，
     * 这里兜住显式置 null 的存量/半配置数据。
     */
    public static final int DEFAULT_TIMEOUT_SECONDS = 60;

    private static final Logger logger = LoggerFactory.getLogger(FunctionActionType.class);

    /**
     * Groovy 评估专用线程池（daemon、按需建线程）：异步规则 fire-and-forget、
     * 同步规则借它做限时执行（超时后调用线程不被挂住）。
     * 先例 {@code VariableComputationService#groovyExecutor}。
     */
    private static final ExecutorService FUNC_EVAL_EXECUTOR = Executors.newCachedThreadPool((r) -> {
        Thread t = new Thread(r, "ontology-action-func-eval");
        t.setDaemon(true);
        return t;
    });

    @FormField(ordinal = 0, validate = {Validator.require})
    public OntologyActionRule functionRule;

    /**
     * 本类别没有对象/链接引用那样的锚点对，直接下发规则 literia（含 ruleType 标签）；
     * 规则半配置（未选）时返回空列表。
     */
    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> desc = Lists.newArrayList();
        if (this.functionRule != null) {
            desc.addAll(this.functionRule.getLiteria());
        }
        return desc;
    }

    @Override
    public RuleGroup getRuleGroup() {
        return RuleGroup.ONTOLOGY_FUNCTION;
    }

    @Override
    public List<RuleType> getAllowedRuleTypes() {
        return List.of(RuleType.FUNCTION_BACKED);
    }

    @Override
    public OntologyActionRule getRule() {
        return functionRule;
    }

    /**
     * 运行时执行函数规则：加载 {@code functionId} 指向的函数 → 按映射行折成
     * 「形参 → 实参」→ 经 {@link OntologyFunction#invoke}（{@code IOntologyFunctionInvoker}
     * 契约）执行。执行策略：{@code async=true} fire-and-forget（失败仅记日志，不阻断
     * Action 事务）；同步按 {@code timeoutSeconds} 限时，超时/失败抛可执行报错。
     *
     * <p>函数返回值当前仅记日志：QUERY 函数在动作语境下没有已建模的回传消费方，
     * 需要时再扩展（如写入参数池供后续规则引用）。
     */
    @Override
    public void executeActionRule(Describable<?> plugin) {
        if (!(this.functionRule instanceof FunctionBackedRule rule)) {
            throw new IllegalStateException("functionRule must be type of "
                    + FunctionBackedRule.class.getSimpleName()
                    + " but now is " + (functionRule == null ? "null" : functionRule.getClass().getName()));
        }
        OntologyPluginMeta pluginMeta = OntologyPluginMeta.createPluginMeta();
        OntologyFunction function = Ontology.loadFunctionDetail(pluginMeta.getDomain(), rule.functionId);
        if (!(function instanceof DefaultOntologyFunction defaultFunc)) {
            throw new IllegalStateException("function:'" + rule.functionId + "' can not be resolved to "
                    + DefaultOntologyFunction.class.getSimpleName()
                    + (function == null ? "(function not found)" : ", illegal impl:" + function.getClass().getName()));
        }

        Map<String, Object> paramValues = buildFunctionParamValues(rule, defaultFunc,
                ObjectActionType.getPluginPropertyVals(plugin));

        if (Boolean.TRUE.equals(rule.async)) {
            FUNC_EVAL_EXECUTOR.submit(() -> {
                try {
                    doInvoke(defaultFunc, paramValues);
                } catch (Throwable t) {
                    // 异步语义：执行失败只记日志，不阻断 Action 事务
                    logger.warn("async function:'{}' execution failed", rule.functionId, t);
                }
            });
            return;
        }

        int timeoutSeconds = rule.timeoutSeconds == null ? DEFAULT_TIMEOUT_SECONDS : rule.timeoutSeconds;
        Future<Object> future = FUNC_EVAL_EXECUTOR.submit(() -> doInvoke(defaultFunc, paramValues));
        try {
            future.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new IllegalStateException("function:'" + rule.functionId
                    + "' execution exceeded timeout (" + timeoutSeconds + "s)");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("function:'" + rule.functionId + "' execution interrupted", e);
        } catch (java.util.concurrent.ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new IllegalStateException("function:'" + rule.functionId + "' execution failed: "
                    + cause.getMessage(), cause);
        }
    }

    private static Object doInvoke(DefaultOntologyFunction function, Map<String, Object> paramValues) {
        Object result = function.invoke(paramValues);
        logger.info("function:'{}' invoked by ontology action, params:{}, result:{}",
                function.getName(), paramValues.keySet(), result);
        return result;
    }

    /**
     * 形参映射行 → 实参映射（包级静态供单测直测）。形参声明的 dataType 参与取值来源的
     * 时间语义判定（{@code buildMappedValues} 的 colTypes 契约：DATE/TIMESTAMP 形参的
     * CURRENT_TIME 来源产出时间语义的值而非字符串）。
     */
    static Map<String, Object> buildFunctionParamValues(FunctionBackedRule rule,
                                                        DefaultOntologyFunction function,
                                                        Map<String, Object> formValues) {
        Map<String, OntologyType> colTypes = new java.util.HashMap<>();
        if (function.getInputParameters() != null) {
            for (FunctionInputParameter param : function.getInputParameters()) {
                if (param != null && StringUtils.isNotEmpty(param.name)) {
                    colTypes.put(param.name, param.dataType);
                }
            }
        }
        return OntologyActionRule.buildMappedValues(rule.parameterMappings, formValues, colTypes);
    }

    @TISExtension
    public static class DefaultDescriptor extends BaseActionTypeDescriptor {

        @Override
        public RuleGroup getRuleGroup() {
            return RuleGroup.ONTOLOGY_FUNCTION;
        }

//        @Override
//        public String getDisplayName() {
//            return "Function";
//        }
    }
}
