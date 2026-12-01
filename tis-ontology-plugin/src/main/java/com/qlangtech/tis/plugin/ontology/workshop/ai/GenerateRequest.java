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

import java.util.Objects;

/**
 * step-20: workshop_ai_generate 端点的请求参数（httpProcess 端点解析后组装，
 * {@link WorkshopAIGenerator#generate(GenerateRequest, ProgressCallback)} 消费）。
 *
 * <p>非 LLM 相关参数的合法性校验在端点层完成（非空 / 长度上限），本 record 只做
 * null 安全。
 *
 * @param ontologyDomainId  目标本体域 id
 * @param moduleName        workshop module 名（落盘目录；模块不存在时快照路径自动创建）
 * @param requirementDesc   用户需求描述
 * @param llmProviderIdentity 指定使用的 LLM Provider identity；null/空 = 由端点层
 *                            选取第一个 isAvailable() 的实例
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public record GenerateRequest(
        String ontologyDomainId,
        String moduleName,
        String requirementDesc,
        String llmProviderIdentity
) {

    public GenerateRequest {
        ontologyDomainId = Objects.requireNonNull(ontologyDomainId, "ontologyDomainId can not be null");
        moduleName = Objects.requireNonNull(moduleName, "moduleName can not be null");
        requirementDesc = Objects.requireNonNull(requirementDesc, "requirementDesc can not be null");
        llmProviderIdentity = (llmProviderIdentity == null) ? "" : llmProviderIdentity;
    }
}
