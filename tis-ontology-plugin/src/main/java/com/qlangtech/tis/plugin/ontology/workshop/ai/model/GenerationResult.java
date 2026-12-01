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

import java.util.List;

/**
 * 生成结果 —— 端点层（WorkshopAIGenerateDesc SSE DONE 事件）返回给前端的摘要。
 *
 * @param createdVariables  新建 Variable 的 identity 清单
 * @param createdWidgets    新建 Widget 的 identity 清单
 * @param createdActions    新建 Action 的名清单（v3.1）
 * @param createdPages      新建 Page 的 identity 清单
 * @param reusedObjectTypes GraphRAG 命中并复用的本体 ObjectType 名
 * @param summary           生成摘要（面向用户的一句话说明）
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public record GenerationResult(
        List<String> createdVariables,
        List<String> createdWidgets,
        List<String> createdActions,
        List<String> createdPages,
        List<String> reusedObjectTypes,
        String summary
) {

    public GenerationResult {
        createdVariables = (createdVariables == null) ? List.of() : List.copyOf(createdVariables);
        createdWidgets = (createdWidgets == null) ? List.of() : List.copyOf(createdWidgets);
        createdActions = (createdActions == null) ? List.of() : List.copyOf(createdActions);
        createdPages = (createdPages == null) ? List.of() : List.copyOf(createdPages);
        reusedObjectTypes = (reusedObjectTypes == null) ? List.of() : List.copyOf(reusedObjectTypes);
    }
}
