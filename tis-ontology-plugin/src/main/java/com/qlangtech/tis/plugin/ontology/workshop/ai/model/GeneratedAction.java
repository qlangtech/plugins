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

import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameters;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType;
import com.qlangtech.tis.plugin.ontology.impl.action.DefaultOntologyAction;

/**
 * step-16.5: 单个 Action 的生成产物（尚未落盘）。
 *
 * <p>混合模式分工：{@code rule}（ObjectActionType 步骤实例，含映射行）由 LLM
 * 浅层生成；{@code params}（参数池）由 {@code ActionParameterMapper} 程序化推导
 * （零幻觉）；{@code host}（DefaultOntologyAction 宿主）由两者组装。
 * 三文件落盘由 {@code ActionPersistence} 执行。
 *
 * @param host   Action 宿主（两步骤：ActionMetadata + ActionRuleSetter）
 * @param params 参数池（submitButton/successMessage=None，displayConfig=Off）
 * @param rule   规则实例（ridParameterName 已程序化固化为 "rid"）
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public record GeneratedAction(
        DefaultOntologyAction host,
        ActionParameters params,
        ObjectActionType rule
) {

    /** Action identity（= metadata.name = rule.ruleName = 落盘文件名） */
    public String actionName() {
        return this.rule.ruleName;
    }
}
