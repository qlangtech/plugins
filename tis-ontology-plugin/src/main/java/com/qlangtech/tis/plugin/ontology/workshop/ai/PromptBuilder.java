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

import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Prompt 构建器 —— 第一轮选型的 system prompt 全文。
 *
 * <p>全部原料来自真实 collector（GraphRAG 检索 + descriptor profile 收集），
 * prompt 里不出现虚构类型/字段名；选型输出统一用 impl FQCN（与
 * ComponentSchemaRegistry / schema 工具入参同键，避免标识符转换）。
 *
 * <p>空本体结果在 {@link #buildSelectionPrompt(String,String)} 内即抛
 * {@link MissingOntologyException}（fail fast，不进 LLM 轮次）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class PromptBuilder {

    private final OntologyContextRetriever ontologyContextRetriever;
    private final WidgetProfileCollector widgetProfileCollector;
    private final VariableProfileCollector variableProfileCollector;

    public PromptBuilder(OntologyContextRetriever ontologyContextRetriever,
                         WidgetProfileCollector widgetProfileCollector,
                         VariableProfileCollector variableProfileCollector) {
        this.ontologyContextRetriever = Objects.requireNonNull(ontologyContextRetriever,
                "ontologyContextRetriever can not be null");
        this.widgetProfileCollector = Objects.requireNonNull(widgetProfileCollector,
                "widgetProfileCollector can not be null");
        this.variableProfileCollector = Objects.requireNonNull(variableProfileCollector,
                "variableProfileCollector can not be null");
    }

    /**
     * 构建选型轮 system prompt。
     *
     * @param ontologyDomainId 本体域 id（向导显式输入）
     * @param requirementDesc  用户需求描述
     * @return prompt 全文 + 白名单原料（widget/variable profile 清单 + 命中的 OT）
     */
    public SystemPromptBundle buildSelectionPrompt(String ontologyDomainId, String requirementDesc) {
        if (StringUtils.isBlank(requirementDesc)) {
            throw new IllegalArgumentException("requirementDesc can not be blank");
        }

        // 1. GraphRAG 检索（空结果在此抛 MissingOntologyException，fail fast）
        RetrievalResult retrieval = ontologyContextRetriever.retrieve(ontologyDomainId, requirementDesc);

        // 2. 组件 profiles
        List<WidgetProfile> widgetProfiles = widgetProfileCollector.collect();
        List<VariableProfile> variableProfiles = variableProfileCollector.collect();

        // 3. system prompt 全文
        String prompt = """
                # 角色
                你是 TIS Workshop 配置生成专家。基于本体库已有定义和用户需求描述，完成组件选型。

                # 知识库：已有本体定义
                """ + ontologyContextRetriever.toPromptSection(retrieval) + "\n"
                + """

                # 可用 Widget（按分类）
                """ + widgetProfileCollector.toPromptSection(widgetProfiles) + "\n"
                + """

                # 可用 Variable 类型
                """ + variableProfileCollector.toPromptSection(variableProfiles) + "\n"
                + """

                # 关键结构约束
                - 所有插件实例用 {impl, vals} 结构（后续生成轮由 JSON Schema 约束，本轮无需展开）
                - Widget 绑定 Variable 的类型契约（生成 Widget 前必须已选好对应类型的 Variable，
                  契约与 ConfigValidator.BINDING_RULES / WidgetOptionHelper 供给方逐字对齐）：
                  ObjectTableWidget.objectSetVar / ObjectListWidget.objectSetVar ← OBJECT_SET 类型变量
                  ChartXYWidget.layers[].dataSourceVar ← OBJECT_SET 类型变量
                  FilterListWidget.objectSetVar ← OBJECT_SET 类型变量
                  FilterListWidget.filterOutputVar ← OBJECT_SET_FILTER 类型变量
                  TimelineWidget.layers[].dataSourceVar ← OBJECT_SET 类型变量
                  TimelineWidget.layers[].selectionVar ← OBJECT_SET 类型变量（可选，选中写回）
                - identity 命名规范：小写字母开头的 snake_case，同模块内不与已有实例重名

                # Action（数据操作）
                需求中出现数据操作意图时生成对应 Action（单对象类型单规则）：
                - "录入/新增/创建" → ruleType CREATE
                - "编辑/修改/更新" → ruleType MODIFY
                - "删除" → ruleType DELETE
                每个 Action: {actionName(snake_case), displayName(中文), objectTypeReference(上文对象类型), ruleType}
                只允许单对象类型单规则；需求未提数据操作则 actions 为空数组。

                # 工具
                需要某个组件的完整字段 schema 时调用：
                - get_widget_schema(impl)：impl 为上文列出的 Widget FQCN
                - get_variable_schema(impl)：impl 为上文列出的 Variable FQCN
                选型前必须先取得所有候选组件的 schema。

                # 本轮任务
                分析需求 → 选出需要的 widget impls、variable impls 和 actions → 输出 JSON：
                { "components": { "widgets": ["Widget FQCN", ...],
                                  "variables": ["Variable FQCN", ...],
                                  "actions": [{"actionName": "create_order", "displayName": "创建订单",
                                               "objectTypeReference": "order", "ruleType": "CREATE"}] },
                  "reasoning": "一句话选型理由" }
                注意 widgets/variables 返回完整 FQCN（与上文清单的 impl 一致，也是 schema 工具的入参）。
                """;

        return new SystemPromptBundle(prompt, retrieval, widgetProfiles, variableProfiles);
    }

    /**
     * 按 impl FQCN 索引全部 Variable profile（生成主循环 step-16 查找用；
     * 每次调用重 collect，量级 = 变量子类数，可忽略）。
     */
    public Map<String, VariableProfile> variableProfilesById() {
        return this.variableProfileCollector.collect().stream()
                .collect(Collectors.toMap(VariableProfile::impl, Function.identity(), (a, b) -> a));
    }

    /** 按 impl FQCN 索引全部 Widget profile（生成主循环 step-16 查找用）。 */
    public Map<String, WidgetProfile> widgetProfilesById() {
        return this.widgetProfileCollector.collect().stream()
                .collect(Collectors.toMap(WidgetProfile::widgetType, Function.identity(), (a, b) -> a));
    }

    /**
     * 生成轮单实例 prompt（Widget）：为 {@code profile} 指向的 Widget 生成一份
     * 扁平 {impl, vals} 配置 JSON。调用方（step-16）拿到回答后走
     * {@link PluginInstanceBuilder#build} 实例化。
     *
     * @param profile            目标 Widget 的 profile（collect 产物）
     * @param requirement        用户需求描述
     * @param availableVarIds    可绑定的变量 identity 清单（**已按绑定契约过滤过类型**，
     *                           如 ObjectTableWidget 的 objectSetVar 只进 OBJECT_SET 型）
     * @param reusedOts          本批复用的本体对象类型名（过滤条件等引用它的属性时取值域）
     * @param availableActions   可绑定的 Action 名池（v3.1：按钮 / 卡片动作的 actionId 取值域；
     *                           空清单 = 需求无数据操作意图）
     * @param existingIdentities 已存在的插件实例 identity 清单（防重名）
     */
    public static String buildWidgetInstancePrompt(WidgetProfile profile, String requirement,
                                            List<String> availableVarIds,
                                            List<String> reusedOts,
                                            List<String> availableActions,
                                            List<String> existingIdentities) {
        if (profile == null) {
            throw new IllegalArgumentException("profile can not be null");
        }
        if (StringUtils.isBlank(requirement)) {
            throw new IllegalArgumentException("requirement can not be blank");
        }
        return """
                # 角色
                你是 TIS Workshop 配置生成专家。为下述 Widget 生成一份配置实例（JSON）。

                # 需求背景
                %s

                # 目标组件
                - impl: `%s`（输出 JSON 的 impl 字段必须是这个 FQCN，一字不差）
                - 组件说明: %s（分类: %s）

                # 绑定约束
                - 可绑定的变量 identity 只能从下列清单中选择（清单已按类型契约过滤）：
                  %s
                - 过滤条件 / 属性引用涉及的对象类型只能是本批复用清单： %s
                - columns 的 prop 必须是该对象类型真实存在的属性名
                - 按钮类字段（onClick/cardActions 的 actionId）只能从 Action 名池中选择（无数据
                  操作意图时留空）： %s

                # identity 规范
                - 小写字母开头的 snake_case；不得与下列已有实例重名： %s

                # 输出要求
                - 只输出一个 JSON 对象：{"impl": "<上述 FQCN>", "vals": { ...各字段扁平值... }}
                - vals 内字段名与取值严格遵守 response_format 的 JSON Schema；schema 未列出的字段不要输出
                - 面向用户展示的文案（如 title）用中文
                """.formatted(requirement, profile.widgetType(),
                StringUtils.defaultString(profile.description()), profile.category(),
                availableVarIds, reusedOts, availableActions, existingIdentities);
    }

    /**
     * 生成轮单实例 prompt（Variable）：为 {@code profile} 指向的 Variable 类型生成
     * 配置实例 JSON。{@code definitionConfig} 是嵌套多态字段，具体实现选项由 schema
     * 的 oneOf（按 variableType 过滤后的候选）约束，prompt 只做意图引导。
     */
    public static String buildVariableInstancePrompt(VariableProfile profile, String requirement,
                                              List<String> reusedOts,
                                              List<String> existingIdentities) {
        if (profile == null) {
            throw new IllegalArgumentException("profile can not be null");
        }
        if (StringUtils.isBlank(requirement)) {
            throw new IllegalArgumentException("requirement can not be blank");
        }
        return """
                # 角色
                你是 TIS Workshop 配置生成专家。为下述 Variable 类型生成一份配置实例（JSON）。

                # 需求背景
                %s

                # 目标组件
                - impl: `%s`（输出 JSON 的 impl 字段必须是这个 FQCN，一字不差）
                - 变量类型: %s，组件说明: %s

                # 取值约束
                - definitionConfig 的 objectType 只能取本批复用清单中的对象类型： %s
                - definitionConfig 的具体实现（id 字段）必须取自 schema oneOf 候选，且与变量类型匹配

                # identity 规范
                - name：小写字母开头的 snake_case；不得与下列已有实例重名： %s

                # 输出要求
                - 只输出一个 JSON 对象：{"impl": "<上述 FQCN>", "vals": { ...各字段扁平值... }}
                - vals 内字段名与取值严格遵守 response_format 的 JSON Schema；schema 未列出的字段不要输出
                - 面向用户展示的文案（如 displayName）用中文
                """.formatted(requirement, profile.impl(),
                profile.variableType(), StringUtils.defaultString(profile.description()),
                reusedOts, existingIdentities);
    }

    /**
     * 选型轮产物：prompt 全文 + 白名单原料。
     *
     * <p>profile 清单供后续（step-12 选型结果白名单校验）直接复用，
     * 不必二次 collect。
     */
    public static class SystemPromptBundle {

        private final String prompt;
        private final RetrievalResult retrieval;
        private final List<WidgetProfile> widgetProfiles;
        private final List<VariableProfile> variableProfiles;

        public SystemPromptBundle(String prompt, RetrievalResult retrieval,
                                  List<WidgetProfile> widgetProfiles,
                                  List<VariableProfile> variableProfiles) {
            this.prompt = Objects.requireNonNull(prompt, "prompt can not be null");
            this.retrieval = Objects.requireNonNull(retrieval, "retrieval can not be null");
            this.widgetProfiles = Objects.requireNonNull(widgetProfiles, "widgetProfiles can not be null");
            this.variableProfiles = Objects.requireNonNull(variableProfiles, "variableProfiles can not be null");
        }

        public String getPrompt() {
            return this.prompt;
        }

        public RetrievalResult getRetrieval() {
            return this.retrieval;
        }

        public List<WidgetProfile> getWidgetProfiles() {
            return this.widgetProfiles;
        }

        public List<VariableProfile> getVariableProfiles() {
            return this.variableProfiles;
        }

        /** 命中并复用的本体 ObjectType 名（供 GenerationResult.reusedObjectTypes） */
        public List<String> getReusedObjectTypes() {
            return this.retrieval.objectTypes();
        }

        /** widget impl FQCN 白名单 */
        public List<String> getWidgetImplWhitelist() {
            return this.widgetProfiles.stream()
                    .map(WidgetProfile::widgetType).collect(Collectors.toList());
        }

        /** variable impl FQCN 白名单 */
        public List<String> getVariableImplWhitelist() {
            return this.variableProfiles.stream()
                    .map(VariableProfile::impl).collect(Collectors.toList());
        }
    }
}
