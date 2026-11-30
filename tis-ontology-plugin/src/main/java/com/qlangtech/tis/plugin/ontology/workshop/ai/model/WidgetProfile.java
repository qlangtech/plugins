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

/**
 * Widget profile —— 第一轮选型 prompt 中的 Widget 摘要（不含详细 schema）。
 *
 * <p>全部字段来自真实 descriptor 元数据：
 * <ul>
 *   <li>{@code widgetType}: {@code descriptor.getId()}，即 impl 键 FQCN</li>
 *   <li>{@code displayName}: {@code descriptor.getDisplayName()}</li>
 *   <li>{@code category}: {@link com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WorkShopWidgetCategory#val}，
 *       经 {@code BaseWidgetDescriptor.getExtractProps()} 序列化读取（禁止类名字符串猜测）</li>
 *   <li>{@code description}: descriptor shortComment</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public record WidgetProfile(
        String widgetType,
        String displayName,
        String category,
        String description
) {
}
