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
 * 组件选型结果 —— 选型轮（tool 循环收敛后）模型的最终产出。
 *
 * <p>两个清单的元素统一为 impl FQCN（与 ComponentSchemaRegistry / tool 入参同键，
 * 避免两种标识符转换）；经白名单校验后才进入生成轮。
 *
 * @param widgetImpls   选中的 Widget impl FQCN 清单
 * @param variableImpls 选中的 Variable 子类 impl FQCN 清单
 * @param actionSpecs   选中的 Action 规格（v3.1：需求含数据操作意图时非空）
 * @param reasoning     模型给出的选型理由
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public record ComponentSelection(
        List<String> widgetImpls,
        List<String> variableImpls,
        List<ActionSpec> actionSpecs,
        String reasoning
) {

    public ComponentSelection {
        widgetImpls = (widgetImpls == null) ? List.of() : List.copyOf(widgetImpls);
        variableImpls = (variableImpls == null) ? List.of() : List.copyOf(variableImpls);
        actionSpecs = (actionSpecs == null) ? List.of() : List.copyOf(actionSpecs);
    }
}
