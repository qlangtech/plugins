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

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ActionSpec;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ComponentSelection;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * step-12: 选型回答 JSON 解析 + 白名单校验。
 *
 * <p>输入为选型收敛轮的模型原文（可能包裹 markdown 代码块，走
 * {@link LLMProvider#parseJsonObjectFromLLMResponse} 容错提取），
 * 输出经白名单校验的 {@link ComponentSelection}：
 * <ul>
 *   <li>{@code components.widgets} / {@code components.variables} 逐项对照
 *       profile 白名单（防模型幻觉出不存在的 impl）</li>
 *   <li>{@code components.actions}（v3.1）：objectTypeReference 须在本批复用 OT
 *       清单内，ruleType ∈ CREATE/MODIFY/DELETE，actionName 须 snake_case</li>
 * </ul>
 *
 * <p>校验失败策略（设计文档定案）：直接抛 {@link GenerationException}，
 * 错误消息**完整列出合法清单**，由上层决定是否整体重试流程。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class SelectionJsonParser {

    /** actionName 命名规范：小写字母开头的 snake_case（与选型 prompt 约定一致） */
    private static final String ACTION_NAME_PATTERN = "^[a-z][a-z0-9_]*$";

    /**
     * @param llmContent 选型收敛轮模型回答原文
     * @param bundle     选型 prompt 产物（携带 widget / variable / OT 三份白名单）
     */
    public ComponentSelection parse(String llmContent, PromptBuilder.SystemPromptBundle bundle) {
        Objects.requireNonNull(bundle, "bundle can not be null");

        JSONObject root = parseRoot(llmContent);
        JSONObject components = root.getJSONObject("components");
        if (components == null) {
            throw new GenerationException("选型回答缺少 components 字段: " + StringUtils.abbreviate(llmContent, 200));
        }

        final List<String> widgetWhitelist = bundle.getWidgetImplWhitelist();
        final List<String> variableWhitelist = bundle.getVariableImplWhitelist();
        final List<String> reusedOTs = bundle.getReusedObjectTypes();

        List<String> widgets = parseStringArray(components, "widgets");
        List<String> variables = parseStringArray(components, "variables");

        // 校验问题聚合：一次回喂模型 / 上层能看到全部问题，而非逐个试错
        List<String> problems = new ArrayList<>();
        validateImplWhitelist("widgets", widgets, widgetWhitelist, problems);
        validateImplWhitelist("variables", variables, variableWhitelist, problems);

        List<ActionSpec> actionSpecs = parseActions(components, reusedOTs, problems);

        if (!problems.isEmpty()) {
            throw new GenerationException("组件选型校验失败: " + String.join("；", problems)
                    + "。合法 widget impl 清单: " + widgetWhitelist
                    + "，合法 variable impl 清单: " + variableWhitelist
                    + "，本批复用对象类型清单: " + reusedOTs);
        }

        String reasoning = StringUtils.defaultString(root.getString("reasoning"));
        return new ComponentSelection(widgets, variables, actionSpecs, reasoning);
    }

    private JSONObject parseRoot(String llmContent) {
        try {
            return LLMProvider.parseJsonObjectFromLLMResponse(llmContent);
        } catch (Exception e) {
            throw new GenerationException(
                    "选型回答不是合法 JSON（含 markdown 包裹容错后仍解析失败）: "
                            + StringUtils.abbreviate(llmContent, 200), e);
        }
    }

    private List<String> parseStringArray(JSONObject components, String key) {
        JSONArray arr = components.getJSONArray(key);
        if (arr == null) {
            throw new GenerationException("选型回答 components 缺少 " + key + " 数组");
        }
        List<String> result = new ArrayList<>(arr.size());
        for (int i = 0; i < arr.size(); i++) {
            String val = arr.getString(i);
            if (StringUtils.isNotBlank(val)) {
                result.add(val.trim());
            }
        }
        return result;
    }

    /** impl 白名单校验（问题聚合进 problems，不立刻抛） */
    private void validateImplWhitelist(String key, List<String> impls,
                                       List<String> whitelist, List<String> problems) {
        for (String impl : impls) {
            if (!whitelist.contains(impl)) {
                problems.add(key + " 含白名单外 impl: [" + impl + "]");
            }
        }
    }

    private List<ActionSpec> parseActions(JSONObject components,
                                          List<String> reusedOTs, List<String> problems) {
        JSONArray actions = components.getJSONArray("actions");
        if (actions == null) {
            return List.of(); // 需求未提数据操作 → 空数组（prompt 已约定）
        }
        List<ActionSpec> specs = new ArrayList<>(actions.size());
        for (int i = 0; i < actions.size(); i++) {
            JSONObject action = actions.getJSONObject(i);
            if (action == null) {
                problems.add("actions[" + i + "] 不是对象");
                continue;
            }
            String actionName = StringUtils.trimToEmpty(action.getString("actionName"));
            String displayName = StringUtils.trimToEmpty(action.getString("displayName"));
            String otRef = StringUtils.trimToEmpty(action.getString("objectTypeReference"));
            String ruleTypeToken = StringUtils.trimToEmpty(action.getString("ruleType"));

            if (!actionName.matches(ACTION_NAME_PATTERN)) {
                problems.add("actions[" + i + "].actionName 不符合 snake_case 规范（小写字母开头）: [" + actionName + "]");
            }
            if (StringUtils.isBlank(displayName)) {
                problems.add("actions[" + i + "].displayName 不能为空");
            }
            if (!reusedOTs.contains(otRef)) {
                problems.add("actions[" + i + "].objectTypeReference 不在本批复用对象类型清单内: [" + otRef + "]");
            }

            ActionSpec.RuleType ruleType;
            try {
                ruleType = ActionSpec.RuleType.parse(ruleTypeToken);
            } catch (IllegalArgumentException e) {
                problems.add("actions[" + i + "].ruleType 非法值: [" + ruleTypeToken
                        + "]，合法取值: [CREATE, MODIFY, DELETE]");
                continue;
            }

            specs.add(new ActionSpec(actionName, displayName, otRef, ruleType));
        }
        return specs;
    }
}
