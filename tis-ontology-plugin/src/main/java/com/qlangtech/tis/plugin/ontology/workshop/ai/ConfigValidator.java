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
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.ChartLayer;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.VariableDefinitionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ChartXYWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.FilterListWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectListWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.TimelineWidget;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * step-14/15: AI 生成实例的合法性校验——identity（命名 / 批内唯一 / 存量撞名）、
 * widget→variable 引用完整性与类型匹配（{@link #BINDING_RULES} 规则表）、
 * definitionConfig 组合合法性（{@link VariableDefinitionConfig#TYPE_DEFINITIONS} 权威）。
 *
 * <h3>命名规范与平台规则的对齐关系（代码锚点）</h3>
 * 平台 {@code Validator.identity}（ tis-builder-api {@code ValidatorCommons}）由两条规则组成：
 * <ol>
 *   <li>{@code pattern_identity = [A-Z\da-z_\-]+}（字母数字下划线减号，拒中文）</li>
 *   <li>{@code PATTERN_FORBID_START_WITH_NUMBER = ^\D.{0,}}（不能以数字开头）</li>
 * </ol>
 * 且两条均 guardNotBlank（空串在平台侧放行，交由 require 拦）。AI 生成流额外约定
 * <b>小写字母开头的 snake_case</b>（与选型/实例 prompt 的承诺一致），即
 * {@link #AI_IDENTITY_PATTERN}：它是上述两条平台规则的<b>子集</b>（另加「小写开头、
 * 不含减号/大写」），故过本类校验的 identity 必然过平台校验——
 * {@code TestValidatorIdentity} 用真实 {@code Validator.identity} 交叉断言钉住这一性质。
 * 平台合法但不合 AI 约定的值（如 {@code Order-Table}）会被本类打回修复环。
 *
 * <h3>与设计文档草图的签名偏差（有意为之）</h3>
 * 草图的 {@code Map<String,String> /* id -&gt; kind *&#47;} 无法表达「批内重复检测」
 * （同 id 出现两次在 Map 里会被静默合并），且 widget / variable / action 分属
 * 三个独立 store（{@code WorkshopWidgetStore} / {@code WorkshopVariableStore} /
 * OntologyEnum.Action store），**跨 kind 重名合法**，扁平 Set 会对存量误报。
 * 故主入口按 kind 分组（{@link IdentityRef} 清单 + kind→存量集合），另提供单 kind
 * 便捷入口覆盖「一次校验一个 kind」的调用形态。
 *
 * <h3>存量 identity 清单来源（调用方核对，step-16/18 传入）</h3>
 * <ul>
 *   <li>widget：{@code WorkshopWidgetStore.listAll()}（:83）→ {@code widget.id}</li>
 *   <li>variable：继承自 {@code AbstractWorkshopEntityStore.listAll()}（:150）→
 *       {@code IdentityName.identityValue()}</li>
 *   <li>action：{@code Ontology.loadAllActions(domain)} → action 名</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class ConfigValidator {

    /**
     * AI 生成 identity 命名规范：小写字母开头的 snake_case。
     * <p>是平台 {@code Validator.identity} 两条规则（{@code pattern_identity} +
     * {@code PATTERN_FORBID_START_WITH_NUMBER}）的子集，见类 javadoc 的对齐说明。
     */
    public static final Pattern AI_IDENTITY_PATTERN = Pattern.compile("[a-z][a-z0-9_]*");

    /**
     * 校验错误，message 面向 LLM 可读（step-16 修复环会原样回喂，故消息自含
     * 违规值、违规类别与修改方向）。
     *
     * @param instanceId 违规的 identity（空串违规时即空串原样保留，不补占位符）
     * @param message    可读错误消息
     */
    public record ValidationError(String instanceId, String message) {

        public ValidationError {
            instanceId = Objects.requireNonNull(instanceId, "instanceId can not be null");
            message = Objects.requireNonNull(message, "message can not be null");
        }
    }

    /**
     * 本批生成实例的 identity 引用。
     *
     * @param id   identity 值（variable 的 name / widget 的 id / action 的 actionName）
     * @param kind 实例种类（自由字符串，如 {@code variable} / {@code widget} / {@code action}；
     *             批内唯一性与存量撞名检查都在 <b>同 kind 内</b>进行——三类实体分属独立 store，
     *             跨 kind 重名合法）
     */
    public record IdentityRef(String id, String kind) {

        public IdentityRef {
            id = Objects.requireNonNull(id, "id can not be null");
            kind = Objects.requireNonNull(kind, "kind can not be null");
        }
    }

    /**
     * kind-aware 主入口。
     *
     * @param newIdentities            本批生成实例清单（允许同 id 重复出现——那正是要检出的）
     * @param existingIdentitiesByKind 模块存量 identity（kind → 集合；生成时模块可能非空）；
     *                                 某 kind 无存量时不放键即可
     */
    public List<ValidationError> validateIdentities(List<IdentityRef> newIdentities,
                                                    Map<String, Set<String>> existingIdentitiesByKind) {
        Objects.requireNonNull(newIdentities, "newIdentities can not be null");
        Objects.requireNonNull(existingIdentitiesByKind, "existingIdentitiesByKind can not be null");

        List<ValidationError> errors = new ArrayList<>();

        // 去重（record equals 按 id+kind）：重复项由第 2 步「批内重复」统一报告，
        // 命名/撞名只按首次出现顺序各报一次，避免重复项把错误清单刷屏。
        List<IdentityRef> uniqueRefs = newIdentities.stream().distinct().collect(Collectors.toList());

        // 1. 命名规范（按首次出现顺序逐项，消息自含 kind 定位）
        for (IdentityRef ref : uniqueRefs) {
            String id = ref.id();
            if (StringUtils.isBlank(id)) {
                errors.add(new ValidationError(id,
                        "kind=" + ref.kind() + " 的 identity 不能为空，请取一个小写字母开头的 snake_case 名称"));
                continue;
            }
            if (!AI_IDENTITY_PATTERN.matcher(id).matches()) {
                errors.add(new ValidationError(id,
                        "identity '" + id + "' 不符合命名规范（须为小写字母开头的 snake_case："
                                + "仅小写字母/数字/下划线，不含中文、大写或减号），kind=" + ref.kind()));
            }
        }

        // 2. 批内重复（同 kind 内统计；重复的报一次并列出次数）
        Map<String, Map<String, Long>> batchCountByKind = new LinkedHashMap<>();
        for (IdentityRef ref : newIdentities) {
            batchCountByKind.computeIfAbsent(ref.kind(), (k) -> new LinkedHashMap<>())
                    .merge(ref.id(), 1L, Long::sum);
        }
        for (Map.Entry<String, Map<String, Long>> kindEntry : batchCountByKind.entrySet()) {
            for (Map.Entry<String, Long> idEntry : kindEntry.getValue().entrySet()) {
                long count = idEntry.getValue();
                if (count > 1) {
                    errors.add(new ValidationError(idEntry.getKey(),
                            "identity '" + idEntry.getKey() + "' 在本批 " + kindEntry.getKey()
                                    + " 清单中重复出现 " + count + " 次，请去重或改名"));
                }
            }
        }

        // 3. 与模块已有实例重名（同 kind 内；重复项已由第 2 步报告，这里按唯一项各报一次）
        for (IdentityRef ref : uniqueRefs) {
            Set<String> existing = existingIdentitiesByKind.getOrDefault(ref.kind(), Set.of());
            if (existing.contains(ref.id())) {
                errors.add(new ValidationError(ref.id(),
                        "identity '" + ref.id() + "' 与模块中已有 " + ref.kind()
                                + " 实例重名，请换一个名字"));
            }
        }

        return errors;
    }

    /**
     * 单 kind 便捷入口（step-16 按 kind 逐批生成时的调用形态）。
     *
     * @param newIds     本批该 kind 的 identity 清单
     * @param existingIds 该 kind 的模块存量 identity
     * @param kind       实例种类（消息定位用）
     */
    public List<ValidationError> validateIdentities(Collection<String> newIds,
                                                    Set<String> existingIds, String kind) {
        Objects.requireNonNull(kind, "kind can not be null");
        List<IdentityRef> refs = newIds.stream()
                .map((id) -> new IdentityRef(id, kind)).collect(Collectors.toList());
        Map<String, Set<String>> existingByKind = new HashMap<>();
        existingByKind.put(kind, Objects.requireNonNullElse(existingIds, Set.of()));
        return this.validateIdentities(refs, existingByKind);
    }

    // ===================================================================
    //  step-15: 引用完整性 + 类型匹配
    // ===================================================================

    /**
     * Widget 绑定规则表 —— <b>逐字段对照真实代码核对</b>（2026-12-01 实测记录，
     * 供给方锚点即 {@code WidgetOptionHelper} 的类型过滤，改动任一侧须同步）：
     *
     * <table>
     *   <tr><th>宿主 impl</th><th>字段路径</th><th>期望 VariableType</th><th>核对锚点</th></tr>
     *   <tr><td>ObjectTableWidget</td><td>objectSetVar</td><td>OBJECT_SET（①）</td>
     *       <td>ObjectTableWidget.DescriptorImpl 构造器 → getObjectSetSourceVariableOptions</td></tr>
     *   <tr><td>ObjectTableWidget</td><td>activeObjectVar</td><td>OBJECT_SET</td>
     *       <td>同上 → getObjectSetVariableOptions</td></tr>
     *   <tr><td>ObjectTableWidget</td><td>selectedObjectsVar</td><td>OBJECT_SET</td>
     *       <td>同上</td></tr>
     *   <tr><td>ObjectListWidget</td><td>objectSetVar</td><td>OBJECT_SET（①）</td>
     *       <td>ObjectListWidget.java:292 → getObjectSetSourceVariableOptions</td></tr>
     *   <tr><td>ObjectListWidget</td><td>activeObjectVar</td><td>OBJECT_SET</td>
     *       <td>ObjectListWidget.java:294 → getObjectSetVariableOptions</td></tr>
     *   <tr><td>ChartXYWidget</td><td>layers[].dataSourceVar</td><td>OBJECT_SET（①）</td>
     *       <td>ChartLayer.DescriptorImpl(:204) → getObjectSetSourceVariableOptions；
     *       数据源在图层不在 widget（SeriesConfig.variable 已删）</td></tr>
     *   <tr><td>ChartXYWidget</td><td>layers[].selectionAsFilterVar</td><td>OBJECT_SET_FILTER（可选）</td>
     *       <td>ChartLayer.DescriptorImpl(:236) → getObjectSetFilterVariableOptions</td></tr>
     *   <tr><td>FilterListWidget</td><td>objectSetVar</td><td>OBJECT_SET</td>
     *       <td>FilterListWidget.java:157 → getObjectSetVariableOptions</td></tr>
     *   <tr><td>FilterListWidget</td><td>filterOutputVar</td><td>OBJECT_SET_FILTER</td>
     *       <td>FilterListWidget.java:158 → getObjectSetFilterVariableOptions</td></tr>
     *   <tr><td>TimelineWidget</td><td>layers[].dataSourceVar</td><td>OBJECT_SET（①）</td>
     *       <td>TimelineLayer.DescriptorImpl → getObjectSetSourceVariableOptions；
     *       数据源在图层不在 widget，Palantir Timeline 只吃 object set（TIME_SERIES_SET
     *       顶层绑定已随多图层改造删除）</td></tr>
     *   <tr><td>TimelineWidget</td><td>layers[].selectionVar</td><td>OBJECT_SET（可选）</td>
     *       <td>TimelineLayer.DescriptorImpl → getObjectSetVariableOptions（含 ExternalInput，
     *       「接收选中项」正是外部写入型的典型用法）</td></tr>
     * </table>
     *
     * ① 标注的「数据源」角色在运行期还有一条<b>定义方式级</b>约束（只接受
     * {@code ObjectSetDefinitionConfig} 定义的变量、排除 ExternalInput 型），它按
     * definitionConfig 类过滤而非 VariableType，本表 v1 只按类型校验，该条留待
     * 取数链路自身的报错兜底（{@code ObjectSetVariable#resolveDataSourceBinding}）。
     *
     * <p>标量绑定（STRING/BOOLEAN/DATE 系，如 HeaderTextWidget.textVariable、
     * CheckboxWidget.checkedVar）暂不收录——v1 范围为本表所列的四族对象绑定 widget，
     * 规则表外的绑定字段一律跳过不校验。
     */
    public static final List<BindingRule> BINDING_RULES = List.of(
            new BindingRule(ObjectTableWidget.class, "objectSetVar",
                    EnumSet.of(VariableType.OBJECT_SET)),
            new BindingRule(ObjectTableWidget.class, "activeObjectVar",
                    EnumSet.of(VariableType.OBJECT_SET)),
            new BindingRule(ObjectTableWidget.class, "selectedObjectsVar",
                    EnumSet.of(VariableType.OBJECT_SET)),
            new BindingRule(ObjectListWidget.class, "objectSetVar",
                    EnumSet.of(VariableType.OBJECT_SET)),
            new BindingRule(ObjectListWidget.class, "activeObjectVar",
                    EnumSet.of(VariableType.OBJECT_SET)),
            new BindingRule(ChartXYWidget.class, "layers[].dataSourceVar",
                    EnumSet.of(VariableType.OBJECT_SET)),
            new BindingRule(ChartXYWidget.class, "layers[].selectionAsFilterVar",
                    EnumSet.of(VariableType.OBJECT_SET_FILTER)),
            new BindingRule(FilterListWidget.class, "objectSetVar",
                    EnumSet.of(VariableType.OBJECT_SET)),
            new BindingRule(FilterListWidget.class, "filterOutputVar",
                    EnumSet.of(VariableType.OBJECT_SET_FILTER)),
            new BindingRule(TimelineWidget.class, "layers[].dataSourceVar",
                    EnumSet.of(VariableType.OBJECT_SET)),
            new BindingRule(TimelineWidget.class, "layers[].selectionVar",
                    EnumSet.of(VariableType.OBJECT_SET)));

    /**
     * 绑定规则行。
     *
     * @param hostImpl      宿主 widget 实现类（匹配 {@code widget.getClass()}，即 impl FQCN）
     * @param fieldPath     字段路径：简单字段 {@code "objectSetVar"}；嵌套列表元素字段
     *                      {@code "layers[].dataSourceVar"}（与 valueChangePipe 的路径语法同形）
     * @param expectedTypes 接受的变量类型（任意其一）
     */
    public record BindingRule(Class<?> hostImpl, String fieldPath, Set<VariableType> expectedTypes) {

        public BindingRule {
            hostImpl = Objects.requireNonNull(hostImpl, "hostImpl can not be null");
            fieldPath = Objects.requireNonNull(fieldPath, "fieldPath can not be null");
            expectedTypes = Objects.requireNonNull(expectedTypes, "expectedTypes can not be null");
        }
    }

    /**
     * 单条变量绑定引用（{@link #extractBindings} 产出 / {@link #validateBindings} 消费）。
     *
     * @param widgetId   宿主 widget 的 identity（错误消息定位）
     * @param widgetImpl 宿主 widget impl FQCN（规则表匹配键）
     * @param fieldPath  绑定字段路径（规则表匹配键）
     * @param varId      绑定的变量 identity
     */
    public record WidgetBinding(String widgetId, String widgetImpl, String fieldPath, String varId) {

        public WidgetBinding {
            widgetId = Objects.requireNonNull(widgetId, "widgetId can not be null");
            widgetImpl = Objects.requireNonNull(widgetImpl, "widgetImpl can not be null");
            fieldPath = Objects.requireNonNull(fieldPath, "fieldPath can not be null");
            varId = Objects.requireNonNull(varId, "varId can not be null");
        }
    }

    /**
     * 从 widget 实例提取变量绑定（SELECTABLE 字段是 {@code public String}，按规则表的
     * fieldPath 反射遍历；值为 null/空 = 未绑定（可选字段），不产出条目。
     * 规则表未收录的 widget 不提取——与 validateBindings 的「表外跳过」口径一致）。
     *
     * @param widgetId 宿主 widget identity（落盘前由调用方赋值；丢失时 identityValue() 会抛）
     */
    public static List<WidgetBinding> extractBindings(String widgetId, WorkshopWidget widget) {
        Objects.requireNonNull(widget, "widget can not be null");
        List<WidgetBinding> result = new ArrayList<>();
        String impl = widget.getClass().getName();
        for (BindingRule rule : BINDING_RULES) {
            if (rule.hostImpl() != widget.getClass()) {
                continue;
            }
            result.addAll(extractPath(widgetId, impl, rule.fieldPath(), widget));
        }
        return result;
    }

    private static List<WidgetBinding> extractPath(String widgetId, String impl,
                                                   String fieldPath, Object host) {
        int nestIdx = fieldPath.indexOf("[].");
        if (nestIdx < 0) {
            String value = readStringField(host, fieldPath);
            return StringUtils.isBlank(value)
                    ? List.of()
                    : List.of(new WidgetBinding(widgetId, impl, fieldPath, value));
        }
        // 嵌套形态 "layers[].dataSourceVar"：中段取 List 逐元素，末段读 String 字段
        String listField = fieldPath.substring(0, nestIdx);
        String leafField = fieldPath.substring(nestIdx + 3);
        Object listVal = readField(host, listField);
        if (!(listVal instanceof List<?> elements)) {
            throw new IllegalStateException("fieldPath '" + fieldPath + "' 中间段 '" + listField
                    + "' 不是 List: " + host.getClass().getName());
        }
        List<WidgetBinding> result = new ArrayList<>();
        for (Object element : elements) {
            if (element == null) {
                continue;
            }
            String value = readStringField(element, leafField);
            if (StringUtils.isNotBlank(value)) {
                result.add(new WidgetBinding(widgetId, impl, fieldPath, value));
            }
        }
        return result;
    }

    private static String readStringField(Object host, String field) {
        Object value = readField(host, field);
        return (value instanceof String s) ? s : null;
    }

    private static Object readField(Object host, String field) {
        try {
            // 绑定字段均为 public @FormField（SELECTABLE 约定），getField 即可
            return host.getClass().getField(field).get(host);
        } catch (ReflectiveOperationException | SecurityException e) {
            throw new IllegalStateException("字段 '" + field + "' 在 "
                    + host.getClass().getName() + " 上解析失败（规则表与真实 @FormField 漂移？）", e);
        }
    }

    /**
     * 引用完整性 + 类型匹配校验。
     *
     * @param widgetBindings {@link #extractBindings} 的产出（或调用方自组）
     * @param varId2Type     变量 identity → 类型（<b>本批 + 存量</b>合并后的全量；
     *                       类型由具体子类固化，恒非 null）
     */
    public List<ValidationError> validateBindings(List<WidgetBinding> widgetBindings,
                                                  Map<String, VariableType> varId2Type) {
        Objects.requireNonNull(widgetBindings, "widgetBindings can not be null");
        Objects.requireNonNull(varId2Type, "varId2Type can not be null");

        Map<String, BindingRule> ruleIndex = BINDING_RULES.stream().collect(Collectors.toMap(
                (rule) -> rule.hostImpl().getName() + "#" + rule.fieldPath(),
                Function.identity(), (a, b) -> a));

        List<ValidationError> errors = new ArrayList<>();
        for (WidgetBinding binding : widgetBindings) {
            BindingRule rule = ruleIndex.get(binding.widgetImpl() + "#" + binding.fieldPath());
            if (rule == null) {
                // 规则表外的绑定字段跳过（v1 不校验未收录的 widget / 标量绑定）
                continue;
            }
            if (StringUtils.isBlank(binding.varId())) {
                continue; // 空绑定 = 未启用（可选字段合法状态）
            }

            // 1. 引用存在性
            VariableType actual = varId2Type.get(binding.varId());
            if (actual == null) {
                errors.add(new ValidationError(binding.varId(),
                        "widget '" + binding.widgetId() + "' 的绑定字段 " + binding.fieldPath()
                                + " 引用了不存在的变量 '" + binding.varId()
                                + "'，可用变量清单: " + varId2Type.keySet()));
                continue;
            }

            // 2. 类型匹配
            if (!rule.expectedTypes().contains(actual)) {
                errors.add(new ValidationError(binding.varId(),
                        "widget '" + binding.widgetId() + "' 的绑定字段 " + binding.fieldPath()
                                + " 需要 " + rule.expectedTypes() + " 类型变量，实际变量 '"
                                + binding.varId() + "' 为 " + actual + " 类型"));
            }
        }
        return errors;
    }

    /**
     * definitionConfig 组合合法性：变量类型 × 定义方式是否落在
     * {@link VariableDefinitionConfig#TYPE_DEFINITIONS} 映射表内（权威判定走
     * {@link VariableDefinitionConfig#supports}，本方法不复制矩阵）。
     */
    public List<ValidationError> validateDefinitionConfigs(List<WorkshopVariable> variables) {
        Objects.requireNonNull(variables, "variables can not be null");
        List<ValidationError> errors = new ArrayList<>();
        for (WorkshopVariable variable : variables) {
            VariableType type = variable.getVariableType();
            VariableDefinitionConfig defConfig = variable.getDefinitionConfig();
            if (defConfig == null) {
                errors.add(new ValidationError(variable.getName(),
                        "变量 '" + variable.getName() + "' 缺少 definitionConfig，无法取值"));
                continue;
            }
            Descriptor<? extends VariableDefinitionConfig> defDesc;
            try {
                defDesc = defConfig.getDescriptor();
            } catch (Exception e) {
                throw new IllegalStateException("变量 '" + variable.getName()
                        + "' 的 definitionConfig descriptor 解析失败（TIS 运行期不可达？）", e);
            }
            if (!VariableDefinitionConfig.supports(type, defDesc)) {
                errors.add(new ValidationError(variable.getName(),
                        "变量 '" + variable.getName() + "' 的类型 " + type
                                + " 不允许定义方式 " + defConfig.getClass().getSimpleName()
                                + "，允许的定义方式: "
                                + VariableDefinitionConfig.definitionsOf(type).stream()
                                .map(Class::getSimpleName).collect(Collectors.toList())));
            }
        }
        return errors;
    }
}
