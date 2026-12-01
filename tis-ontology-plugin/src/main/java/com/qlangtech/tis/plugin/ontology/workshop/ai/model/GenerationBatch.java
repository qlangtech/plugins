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

import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;

import java.util.List;

/**
 * step-16/16.5: 生成主循环（WorkshopAIGenerator.generateInstances）的批产物——
 * 已通过单实例修复环与整批终验、尚未落盘的实例集合。
 *
 * <p>落盘（两阶段 store 写入 + Action 三文件链）由 step-18 消费本 record 执行。
 *
 * @param variables 本批生成的变量实例（顺序 = 选型清单顺序）
 * @param widgets   本批生成的 widget 实例（顺序 = 选型清单顺序）
 * @param actions   本批生成的 Action（v3.1，步骤实例 + 参数池 + 宿主；
 *                  顺序 = 选型清单顺序）
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public record GenerationBatch(
        List<WorkshopVariable> variables,
        List<WorkshopWidget> widgets,
        List<GeneratedAction> actions
) {

    public GenerationBatch {
        variables = (variables == null) ? List.of() : List.copyOf(variables);
        widgets = (widgets == null) ? List.of() : List.copyOf(widgets);
        actions = (actions == null) ? List.of() : List.copyOf(actions);
    }
}
