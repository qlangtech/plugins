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

import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;

/**
 * Variable profile —— 第一轮选型 prompt 中的 Variable 类型摘要。
 *
 * <p>{@code impl} 为 Variable 子类 FQCN（作为 ComponentSchemaRegistry / tool
 * 入参的统一键），{@code variableType} 经子类 {@code getVariableType()} 反查
 * （VariableType 枚举无 type→class 映射 API，扫描扩展点反查是唯一权威来源）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public record VariableProfile(
        String impl,
        VariableType variableType,
        String displayName,
        String description
) {
}
