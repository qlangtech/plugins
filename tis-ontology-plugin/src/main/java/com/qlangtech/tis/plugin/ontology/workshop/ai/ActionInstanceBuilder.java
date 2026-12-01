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
package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.qlangtech.tis.aiagent.llm.ITISJsonSchema;
import com.qlangtech.tis.aiagent.llm.LLMOptionParams;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyValueType;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ActionType;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionMetadata;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameterConfig;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameterMapper;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameters;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionRuleSetter;
import com.qlangtech.tis.plugin.ontology.impl.action.DefaultOntologyAction;
import com.qlangtech.tis.plugin.ontology.impl.action.NoneCustomizeContent;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.CreateObjectRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.DeleteObjectRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.FromParameterValueSource;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.ModifyObjectRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.OntologyActionRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.PropertyMappingConfig;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ActionSpec;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GeneratedAction;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * step-16.5: Action 步骤实例生成（v3.1 混合模式）。
 *
 * <h3>生成深度分工</h3>
 * <table>
 *   <tr><th>层</th><th>由谁生成</th></tr>
 *   <tr><td>规则实例（ObjectActionType：ruleName/objectTypeReference/objectRule/映射行）</td>
 *       <td>LLM（一轮 chatJson + 修复环）</td></tr>
 *   <tr><td>参数池 parameters</td><td><b>程序化</b>（{@link ActionParameterMapper#create} 遍历
 *       OT 属性，零幻觉）</td></tr>
 *   <tr><td>submitButton / successMessage / displayConfig</td>
 *       <td>固定默认（None / None / {@code DisplayConfigOff}）</td></tr>
 *   <tr><td>ridParameterName</td><td>程序化固化 "rid"，不让模型填（LLM 输出直接覆盖）</td></tr>
 * </table>
 *
 * <h3>流程</h3>
 * <ol>
 *   <li>前置校验（fail fast，不产出半残 Action）：OT 存在 + OT 已绑定 DataSource</li>
 *   <li>actionName 查重（本批互斥 + 存量）——程序化层，直接抛不重试</li>
 *   <li>参数池程序化推导（先于规则生成：映射行 parameterRef 校验要引用参数池）</li>
 *   <li>规则实例 LLM 生成 + 修复环（LLM 侧失败回喂；程序化层失败直接抛）</li>
 *   <li>组装宿主（两步骤：ActionMetadata + ActionRuleSetter）</li>
 * </ol>
 * 三文件落盘不在本类（见 {@code ActionPersistence}）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class ActionInstanceBuilder {

    private static final Logger logger = LoggerFactory.getLogger(ActionInstanceBuilder.class);

    /** 单实例修复环重试上限（与 Widget 轮同款） */
    private static final int MAX_FIX_ROUNDS = 3;

    /** Modify/Delete 规则的 rid 参数名：程序化固化，不让模型填 */
    public static final String RID_PARAMETER_NAME = "rid";

    private static final String OBJECT_ACTION_TYPE_IMPL //
            = "com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType";
    private static final String CREATE_RULE_IMPL //
            = "com.qlangtech.tis.plugin.ontology.impl.action.rule.CreateObjectRule";
    private static final String MODIFY_RULE_IMPL //
            = "com.qlangtech.tis.plugin.ontology.impl.action.rule.ModifyObjectRule";
    private static final String DELETE_RULE_IMPL //
            = "com.qlangtech.tis.plugin.ontology.impl.action.rule.DeleteObjectRule";
    private static final String LITERAL_SOURCE_IMPL //
            = "com.qlangtech.tis.plugin.ontology.impl.action.rule.LiteralValueSource";
    private static final String FROM_PARAM_SOURCE_IMPL //
            = "com.qlangtech.tis.plugin.ontology.impl.action.rule.FromParameterValueSource";
    private static final String CURRENT_TIME_SOURCE_IMPL //
            = "com.qlangtech.tis.plugin.ontology.impl.action.rule.CurrentTimeValueSource";

    private final LLMProvider llmProvider;
    private final ComponentSchemaRegistry schemaRegistry;
    private final PluginInstanceBuilder instanceBuilder = new PluginInstanceBuilder();

    public ActionInstanceBuilder(LLMProvider llmProvider, ComponentSchemaRegistry schemaRegistry) {
        this.llmProvider = Objects.requireNonNull(llmProvider, "llmProvider can not be null");
        this.schemaRegistry = Objects.requireNonNull(schemaRegistry, "schemaRegistry can not be null");
    }

    /**
     * 生成单个 Action（不落盘）。
     *
     * @param spec                选型规格（OT × 规则意图 × actionName）
     * @param domainId            本体域 id（loadObjectTypeDetail / 值类型加载用）
     * @param existingActionNames 模块存量 Action 名
     * @param batchActionNames    本批已生成的 Action 名（互斥）
     * @throws GenerationException 前置校验失败 / 重名 / 修复环用尽 / 程序化层失败
     */
    public GeneratedAction build(ActionSpec spec, String domainId,
                                 List<String> existingActionNames, List<String> batchActionNames) {
        Objects.requireNonNull(spec, "spec can not be null");
        if (StringUtils.isBlank(domainId)) {
            throw new GenerationException("ontologyDomainId can not be blank（Action 生成必须挂在具体本体域上）");
        }

        // ══ 程序化层校验：失败直接抛，不重试（它们没有幻觉）══
        if (existingActionNames.contains(spec.actionName()) || batchActionNames.contains(spec.actionName())) {
            throw new GenerationException("Action 名 '" + spec.actionName()
                    + "' 与已有/本批 Action 重名，请在选型轮换一个 actionName");
        }

        // 1. 前置校验（fail fast，不产出半残 Action）
        OntologyObjectType objectType = precheck(spec, domainId);

        // 2. 参数池程序化推导（先于规则生成：parameterRef 校验要引用参数池）
        ActionParameters params = deriveParams(domainId, objectType);
        Set<String> paramIds = params.parameters.stream()
                .map((p) -> p.parameterId).collect(Collectors.toCollection(LinkedHashSet::new));

        // 3. 规则实例 LLM 生成 + 修复环
        ObjectActionType rule = generateRule(spec, domainId, objectType, paramIds);

        // 4. 组装宿主（两步骤：Metadata + RuleSetter）
        return new GeneratedAction(assemble(spec, rule), params, rule);
    }

    /**
     * 前置校验：a. OT 存在（锚点 {@code ObjectActionType} 执行链路开头同款取数）；
     * b. OT 已绑定 DataSource（未绑定时错误信息引导用户先绑定）。
     */
    private OntologyObjectType precheck(ActionSpec spec, String domainId) {
        final OntologyObjectType objectType;
        try {
            objectType = Ontology.loadObjectTypeDetail(domainId, spec.objectTypeReference());
        } catch (Exception e) {
            throw new GenerationException("Action '" + spec.actionName() + "' 前置校验失败: 对象类型 '"
                    + spec.objectTypeReference() + "' 在本体域 '" + domainId + "' 中不存在（"
                    + StringUtils.defaultIfBlank(e.getMessage(), e.getClass().getSimpleName())
                    + "），请先在本体库中创建该对象类型");
        }
        if (objectType == null) {
            throw new GenerationException("Action '" + spec.actionName() + "' 前置校验失败: 对象类型 '"
                    + spec.objectTypeReference() + "' 在本体域 '" + domainId + "' 中不存在，"
                    + "请先在本体库中创建该对象类型");
        }
        if (objectType.getDataSourceBinding() == null || !objectType.getDataSourceBinding().hasBound()) {
            throw new GenerationException("Action '" + spec.actionName() + "' 前置校验失败: 对象类型 '"
                    + spec.objectTypeReference() + "' 尚未绑定数据源，请先为该对象类型绑定数据源后重试");
        }
        return objectType;
    }

    /**
     * 参数池程序化推导：{@link ActionParameterMapper#create} 遍历 OT 属性
     * （同 {@code ObjectActionType.getEnumableCandidateSet} 的既有口径——值约束优先、
     * 本体类型兜底，降级不抛），submitButton / successMessage 固定 None，
     * displayConfig 固定 {@code DisplayConfigOff}。
     */
    ActionParameters deriveParams(String domainId, OntologyObjectType objectType) {
        Map<String, OntologyValueType> valueTypes = ActionParameterMapper.loadValueTypes(domainId);
        ActionParameters params = new ActionParameters();
        List<ActionParameterConfig> parameters = new ArrayList<>();
        int order = 0;
        for (OntologyProperty col : objectType.getCols()) {
            ActionParameterConfig config = ActionParameterMapper.create(col, valueTypes);
            // order 是「参数池 → 扁平运行时表单」的排序键（ActionFormDescriptorBuilder 必查），
            // ActionParameterMapper.create 不填（它服务的是候选集），按属性顺序补齐
            config.order = ++order;
            parameters.add(config);
        }
        params.parameters = parameters;
        params.submitButton = new NoneCustomizeContent();
        params.successMessage = new NoneCustomizeContent();
        // displayConfig 字段初始化器已是 DisplayConfigOff
        return params;
    }

    /**
     * 规则实例 LLM 生成 + 修复环：LLM 只出浅层 JSON（规则类型、映射行三态 source），
     * 线格式由 step-13 管线还原；映射行 target ⊆ OT 属性、parameterRef ⊆ 参数池、
     * ruleType ↔ objectRule 类型匹配进修复环校验（这些是 LLM 侧的幻觉点）。
     */
    private ObjectActionType generateRule(ActionSpec spec, String domainId,
                                          OntologyObjectType objectType, Set<String> paramIds) {
        ITISJsonSchema schema = this.schemaRegistry.getActionTypeSchema();
        Set<String> otPropNames = objectType.getCols().stream()
                .map(OntologyProperty::getName).collect(Collectors.toCollection(LinkedHashSet::new));

        String prompt = buildRulePrompt(spec, otPropNames, paramIds);
        String lastError = null;
        for (int fix = 0; fix <= MAX_FIX_ROUNDS; fix++) {
            LLMProvider.LLMResponse resp = this.llmProvider.chatJson(
                    IAgentContext.createNull(),
                    new UserPrompt("workshop_ai_action_generate", prompt),
                    List.of(), schema, new LLMOptionParams());
            if (!resp.isSuccess()) {
                throw new GenerationException("Action '" + spec.actionName()
                        + "' 规则生成轮 LLM 调用失败: " + StringUtils.defaultString(resp.getErrorMessage()));
            }
            try {
                ObjectActionType rule = this.instanceBuilder.build(resp.getContent(), ObjectActionType.class);
                List<String> errs = validateRule(rule, spec, otPropNames, paramIds);
                if (errs.isEmpty()) {
                    // 程序化固化两处不让模型填的值
                    rule.ruleName = spec.actionName();
                    forceRidParameterName(rule);
                    if (fix > 0) {
                        logger.info("action rule {} converged after {} fix round(s)", spec.actionName(), fix);
                    }
                    return rule;
                }
                lastError = String.join("；", errs);
                prompt = appendErrors(prompt, errs);
            } catch (Exception e) {
                lastError = StringUtils.defaultIfBlank(e.getMessage(), e.getClass().getName());
                prompt = appendErrors(prompt, List.of(lastError));
            }
        }
        throw new GenerationException("Action '" + spec.actionName() + "' 规则生成失败(重试 "
                + MAX_FIX_ROUNDS + " 次后仍未收敛)，最后错误: " + lastError);
    }

    /** 程序化固化 ridParameterName（Modify/Delete），LLM 输出直接覆盖（默认 "rid"，不让模型填） */
    private static void forceRidParameterName(ObjectActionType rule) {
        if (rule.objectRule instanceof ModifyObjectRule modifyRule) {
            modifyRule.ridParameterName = RID_PARAMETER_NAME;
        } else if (rule.objectRule instanceof DeleteObjectRule deleteRule) {
            deleteRule.ridParameterName = RID_PARAMETER_NAME;
        }
    }

    /** LLM 侧修复环校验：ruleType ↔ objectRule 类型匹配 / 映射行 target ⊆ OT 属性 / parameterRef ⊆ 参数池 */
    static List<String> validateRule(ObjectActionType rule, ActionSpec spec,
                                             Set<String> otPropNames, Set<String> paramIds) {
        List<String> errors = new ArrayList<>();
        Class<? extends OntologyActionRule> expectRule = ruleClassOf(spec.ruleType());
        if (!expectRule.isInstance(rule.objectRule)) {
            errors.add("objectRule 的实现应为 " + expectRule.getSimpleName()
                    + "（ruleType=" + spec.ruleType() + "，$id 取 " + ruleImplOf(spec.ruleType())
                    + "），实际为 "
                    + (rule.objectRule == null ? "null" : rule.objectRule.getClass().getSimpleName()));
            return errors; // 规则类型错了，映射行校验无意义
        }
        List<PropertyMappingConfig> mappings = mappingsOf(rule.objectRule);
        if (mappings != null) {
            for (PropertyMappingConfig mapping : mappings) {
                if (!otPropNames.contains(mapping.target)) {
                    errors.add("映射行 target '" + mapping.target
                            + "' 不是对象类型 '" + spec.objectTypeReference()
                            + "' 的真实属性，可用属性清单: " + otPropNames);
                }
                if (mapping.source instanceof FromParameterValueSource fromSource
                        && !paramIds.contains(fromSource.parameterRef)) {
                    errors.add("映射行 '" + mapping.target + "' 的 parameterRef '"
                            + fromSource.parameterRef + "' 不在本 Action 参数池中，可用参数清单: " + paramIds);
                }
            }
        }
        return errors;
    }

    private static Class<? extends OntologyActionRule> ruleClassOf(ActionSpec.RuleType ruleType) {
        return switch (ruleType) {
            case CREATE -> CreateObjectRule.class;
            case MODIFY -> ModifyObjectRule.class;
            case DELETE -> DeleteObjectRule.class;
        };
    }

    private static String ruleImplOf(ActionSpec.RuleType ruleType) {
        return switch (ruleType) {
            case CREATE -> CREATE_RULE_IMPL;
            case MODIFY -> MODIFY_RULE_IMPL;
            case DELETE -> DELETE_RULE_IMPL;
        };
    }

    /** 取规则上的映射行（Create/Modify 有，Delete 无） */
    private static List<PropertyMappingConfig> mappingsOf(OntologyActionRule objectRule) {
        if (objectRule instanceof CreateObjectRule createRule) {
            return createRule.propertyMappings;
        } else if (objectRule instanceof ModifyObjectRule modifyRule) {
            return modifyRule.propertyMappings;
        }
        return null;
    }

    /**
     * 规则生成轮 prompt：Action 名 / OT / 规则类型 / 映射行三态 source 要求
     * （createdAt 等时间字段 → CurrentTimeValueSource；字面量默认值 → LiteralValueSource；
     * 其余 FromParameterValueSource 按参数名引用；ridParameterName 不由模型填）。
     */
    private static String buildRulePrompt(ActionSpec spec, Set<String> otPropNames, Set<String> paramIds) {
        return """
                # 角色
                你是 TIS Workshop 配置生成专家。为下述 Action 生成规则配置（JSON）。

                # 目标
                - actionName: %s（displayName: %s）
                - 目标对象类型: %s，其属性清单（映射行 target 只能从中选）: %s
                - 规则类型: %s

                # 映射行要求（objectRule.propertyMappings）
                - target 必须是上述属性清单中的真实属性名，逐个属性一行
                - source 三选一（$id 用对应 impl FQCN）：
                  1) 时间戳/日期类属性（如 createdAt、updatedAt）→ "%s"（无字段）
                  2) 有明确固定默认值的属性 → "%s"，literalValue 填默认值字符串
                  3) 其余属性 → "%s"，parameterRef 必须取自本 Action 参数池: %s
                - 不要为「主键 / rid 类」属性生成映射行

                # 输出要求
                - 只输出一个 JSON 对象：{"impl": "%s", "vals": {
                    "ruleName": "%s",
                    "objectTypeReference": "%s",
                    "objectRule": {"$id": "%s", "propertyMappings": [ ... ] } } }
                - vals 内字段名与取值严格遵守 response_format 的 JSON Schema
                """.formatted(spec.actionName(), spec.displayName(),
                spec.objectTypeReference(), otPropNames, spec.ruleType(),
                CURRENT_TIME_SOURCE_IMPL, LITERAL_SOURCE_IMPL, FROM_PARAM_SOURCE_IMPL, paramIds,
                OBJECT_ACTION_TYPE_IMPL, spec.actionName(), spec.objectTypeReference(),
                ruleImplOf(spec.ruleType()));
    }

    /**
     * 组装宿主：两步骤（ActionMetadata + ActionRuleSetter），数组长度 ===
     * {@code DefaultDesc.getStepDescriptionList().size()}（当前 2）。
     */
    private DefaultOntologyAction assemble(ActionSpec spec, ObjectActionType rule) {
        ActionMetadata metadata = new ActionMetadata();
        metadata.name = spec.actionName();
        metadata.displayName = spec.displayName();
        metadata.description = spec.displayName() + "（AI 生成）";

        ActionRuleSetter ruleSetter = new ActionRuleSetter();
        // 必须是真正的 ArrayList（XStream 反射序列化对 Arrays.asList 会炸，见
        // TestActionRuleSetterPersistence 同一处注释）
        List<ActionType> rules = new ArrayList<>();
        rules.add(rule);
        ruleSetter.actionTypes = rules;

        DefaultOntologyAction host = new DefaultOntologyAction();
        host.setSteps(new OneStepOfMultiSteps[]{metadata, ruleSetter});
        return host;
    }

    private static String appendErrors(String prompt, List<String> errors) {
        return prompt + "\n\n# 上一次输出的问题（必须全部修正后，重新输出完整 JSON）\n- "
                + String.join("\n- ", errors);
    }
}
