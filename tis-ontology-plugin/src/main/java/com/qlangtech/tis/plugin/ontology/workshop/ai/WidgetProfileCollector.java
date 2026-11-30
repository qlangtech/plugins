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

import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.BaseWidgetDescriptor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WorkShopWidgetCategory;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.TIS;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Widget profile 收集器 —— 第一轮选型 prompt 的「可用组件清单」原料。
 *
 * <p>全部字段来自真实 descriptor 元数据，<b>零类名字符串猜测、零反射 hack</b>：
 * <ul>
 *   <li>{@code widgetType}: {@code descriptor.getId()}（impl 键 FQCN）</li>
 *   <li>{@code displayName}: {@code descriptor.getDisplayName()}</li>
 *   <li>{@code category}: 窄化到 {@link BaseWidgetDescriptor} 取
 *       {@code getWidgetType().category.val}（{@link WorkShopWidgetCategory}，
 *       与前端调色板分组同源）；非该基类的 descriptor 兜底 {@code custom}</li>
 *   <li>{@code description}: descriptor 实现
 *       {@link DescriptorUseableShortComment} 时取 {@code shortComment()}，
 *       否则空串（displayName 即主要信息）</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class WidgetProfileCollector {

    public List<WidgetProfile> collect() {
        DescriptorExtensionList<IWorkshopWidget, Descriptor<IWorkshopWidget>> descriptors =
                TIS.get().getDescriptorList(IWorkshopWidget.class);

        List<WidgetProfile> profiles = new ArrayList<>();
        for (Descriptor<IWorkshopWidget> desc : descriptors) {
            profiles.add(new WidgetProfile(
                    desc.getId(),
                    desc.getDisplayName(),
                    extractCategory(desc),
                    extractDescription(desc)));
        }
        return profiles;
    }

    private String extractCategory(Descriptor<IWorkshopWidget> desc) {
        if (desc instanceof BaseWidgetDescriptor) {
            WorkShopWidgetCategory category = ((BaseWidgetDescriptor<IWorkshopWidget>) desc).getWidgetType().category;
            if (category != null) {
                return category.val;
            }
        }
        return WorkShopWidgetCategory.CUSTOM.val;
    }

    private String extractDescription(Descriptor<IWorkshopWidget> desc) {
        if (desc instanceof DescriptorUseableShortComment) {
            return StringUtils.trimToEmpty(((DescriptorUseableShortComment) desc).shortComment());
        }
        return StringUtils.EMPTY;
    }

    /**
     * profile 清单转 prompt 片段：按 category 分组（{@link LinkedHashMap} 保持
     * 稳定顺序），尾部附 schema 工具指引。
     */
    public String toPromptSection(List<WidgetProfile> profiles) {
        Objects.requireNonNull(profiles, "profiles can not be null");

        Map<String, List<WidgetProfile>> byCategory = new LinkedHashMap<>();
        for (WidgetProfile profile : profiles) {
            byCategory.computeIfAbsent(profile.category(), (k) -> new ArrayList<>()).add(profile);
        }

        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, List<WidgetProfile>> entry : byCategory.entrySet()) {
            sb.append("### ").append(entry.getKey()).append("\n");
            for (WidgetProfile profile : entry.getValue()) {
                sb.append("**").append(profile.displayName()).append("**\n");
                sb.append("- impl: `").append(profile.widgetType()).append("`\n");
                if (StringUtils.isNotEmpty(profile.description())) {
                    sb.append("- 说明: ").append(profile.description()).append("\n");
                }
                sb.append("\n");
            }
        }
        sb.append("需要某个组件的完整字段 schema 时，调用工具 get_widget_schema(impl) 获取。\n");
        return sb.toString();
    }
}
