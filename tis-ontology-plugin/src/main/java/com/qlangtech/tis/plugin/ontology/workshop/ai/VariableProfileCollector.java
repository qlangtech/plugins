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

import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Variable profile 收集器 —— 第一轮选型 prompt 的「可用 Variable 类型清单」原料。
 *
 * <p>类型映射的权威来源是 descriptor 而非实例：{@code WorkshopVariable.BasicDescriptor}
 * 构造时即持有 {@code VariableType}（{@code getVariableType()} 直接类型调用），
 * <b>无需实例化 Variable 子类</b>。
 *
 * <p>12 个类型子类（{@code model/variable/} 包）各自实现
 * {@code getVariableType()}，与 descriptor 构造参数必须一致
 * —— 两处不一致由既有契约测试钉住，本类只信 descriptor 侧。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class VariableProfileCollector {

    public List<VariableProfile> collect() {
        DescriptorExtensionList<WorkshopVariable, Descriptor<WorkshopVariable>> descriptors =
                TIS.get().getDescriptorList(WorkshopVariable.class);

        List<VariableProfile> profiles = new ArrayList<>();
        for (Descriptor<WorkshopVariable> desc : descriptors) {
            if (!(desc instanceof WorkshopVariable.BasicDescriptor)) {
                // 类型映射缺失是硬错误（后续绑定校验依赖 VariableType 一致性），不静默跳过
                throw new IllegalStateException(
                        "variable descriptor must extend BasicDescriptor: " + desc.getClass().getName());
            }
            WorkshopVariable.BasicDescriptor basicDesc = (WorkshopVariable.BasicDescriptor) desc;
            profiles.add(new VariableProfile(
                    desc.getId(),
                    basicDesc.getVariableType(),
                    desc.getDisplayName(),
                    StringUtils.trimToEmpty(basicDesc.shortComment())));
        }
        return profiles;
    }

    /**
     * profile 清单转 prompt 片段：逐类型列出 displayName / impl / 说明，
     * 关键类型的绑定角色点明（与 step-15 校验规则表同源的事实），尾部附工具指引。
     */
    public String toPromptSection(List<VariableProfile> profiles) {
        Objects.requireNonNull(profiles, "profiles can not be null");

        StringBuilder sb = new StringBuilder();
        for (VariableProfile profile : profiles) {
            sb.append("**").append(profile.displayName()).append("**\n");
            sb.append("- impl: `").append(profile.impl()).append("`\n");
            if (StringUtils.isNotEmpty(profile.description())) {
                sb.append("- 说明: ").append(profile.description()).append("\n");
            }
            sb.append("\n");
        }
        sb.append("""
                **关键类型的绑定角色**（Widget 数据源契约）：
                - OBJECT_SET：对象集合，表格/列表类 Widget（objectSetVar）的数据源
                - TIME_SERIES_SET：时间序列，趋势图（chart-xy）的数据源
                - OBJECT_SET_FILTER：过滤条件，值由运行时交互（过滤组件/图表刷选）写入
                - 标量类型（STRING/NUMERIC 等）：文本框、日期选择器等单值控件的数据源

                需要某个类型的完整字段 schema 时，调用工具 get_variable_schema(impl) 获取。
                """);
        return sb.toString();
    }

    /**
     * 类型唯一性断言辅助：同一 {@link VariableType} 不应出现两个 descriptor
     * （两个子类映射同一枚举 = 配置矛盾）。供单测与运行期校验使用。
     */
    public static Map<VariableType, List<VariableProfile>> groupByType(List<VariableProfile> profiles) {
        Map<VariableType, List<VariableProfile>> grouped = new EnumMap<>(VariableType.class);
        for (VariableProfile profile : profiles) {
            grouped.computeIfAbsent(profile.variableType(), (k) -> new ArrayList<>()).add(profile);
        }
        return grouped;
    }
}
