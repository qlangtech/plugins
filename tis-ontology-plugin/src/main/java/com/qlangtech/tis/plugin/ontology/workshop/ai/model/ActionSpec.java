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
package com.qlangtech.tis.plugin.ontology.workshop.ai.model;

import java.util.Objects;

/**
 * Action 选型规格 —— 选型轮对单个 Action 的意图级描述（v3.1 混合模式：
 * 选型由 LLM 决定，步骤实例生成由 step-16.5 的 ActionInstanceBuilder 接手）。
 *
 * <p>单对象类型单规则边界：每个 ActionSpec 只绑定一个 ObjectType、
 * 一种规则意图；ruleType 是意图级粗分类（与选型 prompt 的 CRUD 映射一致），
 * 到 step-16.5 才映射为具体规则实现（如 CREATE → CreateObjectRule）。
 *
 * @param actionName          Action identity，小写字母开头的 snake_case
 * @param displayName         中文显示名
 * @param objectTypeReference 目标对象类型 identity（必须在本批复用 OT 清单内）
 * @param ruleType            规则意图（CREATE / MODIFY / DELETE）
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public record ActionSpec(
        String actionName,
        String displayName,
        String objectTypeReference,
        RuleType ruleType
) {

    public ActionSpec {
        actionName = Objects.requireNonNull(actionName, "actionName can not be null");
        displayName = Objects.requireNonNull(displayName, "displayName can not be null");
        objectTypeReference = Objects.requireNonNull(objectTypeReference, "objectTypeReference can not be null");
        ruleType = Objects.requireNonNull(ruleType, "ruleType can not be null");
    }

    /**
     * 规则意图枚举（选型轮线格式 token；与
     * {@code com.qlangtech.tis.plugin.ontology.impl.action.rule.RuleType}
     * 的具体规则枚举是两层概念——本枚举是选型意图，由 step-16.5 映射到具体规则）。
     */
    public enum RuleType {
        /** 录入/新增/创建 */
        CREATE,
        /** 编辑/修改/更新 */
        MODIFY,
        /** 删除 */
        DELETE;

        /** 解析线格式 token，未知值抛 IllegalArgumentException（由解析层转校验错误） */
        public static RuleType parse(String token) {
            return valueOf(token);
        }
    }
}
