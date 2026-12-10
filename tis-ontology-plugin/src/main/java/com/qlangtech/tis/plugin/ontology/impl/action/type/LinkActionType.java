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

package com.qlangtech.tis.plugin.ontology.impl.action.type;

import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Lists;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.manage.common.OptionWithEndType;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ds.DataSourceFactory;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyLinker;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameterConfig;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameters;
import com.qlangtech.tis.plugin.ontology.impl.action.ObjectReferenceDataType;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.AdapterRuleVisitor;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.CreateLinkRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.DeleteLinkRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.OntologyActionRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.RuleGroup;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.RuleType;
import com.qlangtech.tis.plugin.ontology.impl.linker.Cardinality;
import com.qlangtech.tis.plugin.ontology.impl.linker.DefaultOntologyLinker;
import com.qlangtech.tis.plugin.ontology.impl.linker.JoinReference;
import com.qlangtech.tis.plugin.ontology.impl.linker.LinkResources;
import com.qlangtech.tis.plugin.ontology.impl.linker.RelationshipType;
import com.qlangtech.tis.plugin.ontology.impl.linker.RelationshipTypeBackingObjectType;
import com.qlangtech.tis.plugin.ontology.impl.linker.RelationshipTypeJoinTableDataset;
import com.qlangtech.tis.plugin.ontology.impl.linker.RelationshipTypeObjectTypeForeignKeys;
import com.qlangtech.tis.plugin.ontology.impl.objtype.DataSourceBinding;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectSetRowQuery;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeBinding;
import com.qlangtech.tis.runtime.module.action.IParamGetter;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Link Action Type - 链接操作
 * <p>
 * 对应 Ontology Link 操作，包括：
 * - CREATE_LINK: 创建链接
 * - DELETE_LINK: 删除链接
 *
 * <p><b>链接实例没有独立存储</b>：{@link OntologyLinker} 只是声明式的类型元数据，
 * 真正的链接落在对象表的外键列或连接表（join / backing object type）里。因此这里按
 * {@link RelationshipType} 把链接操作翻译成对底层表的 DML，见 {@link LinkActionExecutor}。
 *
 * <p>Action 级的 {@link #linkTypeReference} 是链接类型的唯一权威来源；规则上的
 * {@code linkTypeName} 仅为兼容旧配置保留（见 {@link #resolveLinkTypeId(String, OntologyActionRule)}）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/7
 */
public class LinkActionType extends ActionType {

    /**
     * Action 级字段名：链接类型引用（SELECTABLE，候选=当前域 Linker 列表）。
     */
    public static final String KEY_LINK_TYPE_REFERENCE = "linkTypeReference";
    /**
     * valueChangePipe 落点：{@code linkRule}（type-13 元素）行内子字段，点号穿透；toField 须字典序。
     */
    public static final String KEY_PIPE_SOURCE_RID_PARAM = "linkRule.sourceObjectRidParam";
    public static final String KEY_PIPE_TARGET_RID_PARAM = "linkRule.targetObjectRidParam";

    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String linkTypeReference;

    @FormField(ordinal = 1, validate = {Validator.require})
    public OntologyActionRule linkRule;

    /**
     * 链接类型引用作锚点对，规则 literia（含 ruleType 标签）随后；规则半配置（未选）时跳过。
     */
    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> desc = Lists.newArrayList(new UDFDesc(KEY_LINK_TYPE_REFERENCE, this.linkTypeReference));
        if (this.linkRule != null) {
            desc.addAll(this.linkRule.getLiteria());
        }
        return desc;
    }

    /**
     * 把运行时表单翻译成对对象表 / 连接表的读写。
     */
    @Override
    public void executeActionRule(Describable<?> plugin) {
        executeActionRule(plugin, false);
    }

    /**
     * {@code deleteConfirmed} 对链接无意义（删除链接本身就是模态框里的显式操作），
     * 保留该重载以对齐 {@link ActionType} 的执行入口。
     */
    @Override
    public void executeActionRule(Describable<?> plugin, boolean deleteConfirmed) {
        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta();
        OntologyActionRule rule = requireRule();
        // 前置准备（链接定义 + 运行时表单值）留在 accept 之外，两种规则共用同一份；
        // 规则类型分派走 visitor 双分发，与 ObjectActionType 同构
        LinkDefinition definition = loadDefinition(meta.getDomain(), rule);
        Map<String, Object> values = ObjectActionType.getPluginPropertyVals(plugin);
        rule.accept(new AdapterRuleVisitor(true) {
            @Override
            public void visit(DeleteLinkRule rule) {
                LinkActionExecutor.executeDelete(definition, rule, values);
            }

            @Override
            public void visit(CreateLinkRule rule) {
                LinkActionExecutor.executeCreate(definition, rule, values);
            }
        });
    }

    public LinkDefinition loadDefinition(String domain, OntologyActionRule rule) {
        return resolveDefinition(domain, resolveLinkTypeId(this.linkTypeReference, rule));
    }

    /**
     * 只凭 Action 级 {@code linkTypeReference} 解析链接定义，不依赖规则实例。
     *
     * <p>用于表单项级联渲染：管道渲染期拿不到 {@code linkRule}（可描述字段不能作为 pipe source），
     * 但源/目标对象类型只由链接类型决定，因此这里走与执行链路同一套解析逻辑。
     */
    static LinkDefinition loadDefinitionByLinkType(String domain, String linkTypeReference) {
        // 规则传 null ⇒ 不会去读 legacy linkTypeName；Action 级为空时直接抛「未配置链接类型」，由调用方吞掉
        return resolveDefinition(domain, resolveLinkTypeId(linkTypeReference, null));
    }

    private static LinkDefinition resolveDefinition(String domain, String linkTypeId) {
        OntologyLinker linker = OntologyLinker.load(domain, linkTypeId);
        if (linker == null) {
            throw new IllegalStateException("link type not found: '" + linkTypeId + "' (ontology:" + domain + ")");
        }
        return LinkDefinition.resolve(domain, linker.getLinkResourcesStep());
    }

    /**
     * Action 级 linkTypeReference 与规则上的旧 linkTypeName 的优先级：
     * <ol>
     *   <li>Action 级非空 → 以它为准；旧值非空但不一致则报错（避免静默按错类型执行）；</li>
     *   <li>Action 级为空、旧值非空 → 回退旧值，兼容升级前保存的 Action；</li>
     *   <li>都为空 → 报配置错误。</li>
     * </ol>
     */
    static String resolveLinkTypeId(String actionLinkTypeReference, OntologyActionRule rule) {
        String ruleLinkTypeName = ruleLinkTypeName(rule);
        if (StringUtils.isNotBlank(actionLinkTypeReference)) {
            if (StringUtils.isNotBlank(ruleLinkTypeName) && !actionLinkTypeReference.equals(ruleLinkTypeName)) {
                throw new IllegalStateException("linkTypeName '" + ruleLinkTypeName
                        + "' 与 Action 的 linkTypeReference '" + actionLinkTypeReference
                        + "' 不一致；请以 Action 的 linkTypeReference 为准，并清空规则中的旧值");
            }
            return actionLinkTypeReference;
        }
        if (StringUtils.isNotBlank(ruleLinkTypeName)) {
            return ruleLinkTypeName;
        }
        throw new IllegalStateException("未配置链接类型：请在 Action 的 linkTypeReference 中选择链接类型");
    }

    static String ruleLinkTypeName(OntologyActionRule rule) {
        if (rule instanceof CreateLinkRule createRule) {
            return createRule.linkTypeName;
        }
        if (rule instanceof DeleteLinkRule deleteRule) {
            return deleteRule.linkTypeName;
        }
        return null;
    }

    /**
     * 规则参数池里承载源对象 RID 的字段名。
     */
    static String sourceRidParamName(OntologyActionRule rule) {
        String name = null;
        if (rule instanceof CreateLinkRule createRule) {
            name = createRule.sourceObjectRidParam;
        } else if (rule instanceof DeleteLinkRule deleteRule) {
            name = deleteRule.sourceObjectRidParam;
        } else {
            throw unsupportedRule(rule);
        }
        return requireText(name, "sourceObjectRidParam");
    }

    /**
     * 规则参数池里承载目标对象 RID 的字段名。
     */
    static String targetRidParamName(OntologyActionRule rule) {
        String name = null;
        if (rule instanceof CreateLinkRule createRule) {
            name = createRule.targetObjectRidParam;
        } else if (rule instanceof DeleteLinkRule deleteRule) {
            name = deleteRule.targetObjectRidParam;
        } else {
            throw unsupportedRule(rule);
        }
        return requireText(name, "targetObjectRidParam");
    }

    private static IllegalStateException unsupportedRule(OntologyActionRule rule) {
        return new IllegalStateException("unsupported link rule: "
                + (rule == null ? "null" : rule.getClass().getName()));
    }

    private OntologyActionRule requireRule() {
        return Objects.requireNonNull(this.linkRule, "linkRule can not be null");
    }

    /**
     * 供 {@code resolveRuntimeForm} 回传的链接运行时元信息：源/目标对象类型、两个 RID 字段名，
     * 以及目标对象选择器用来渲染 label 的属性。
     *
     * <p>参数池缺参数时直接抛错，前端据此在打开模态框时就禁用提交，而不是等用户点提交后
     * 收到后端的「can not find parameter」。
     */
    public JSONObject resolveLinkMetadata(String domain, ActionParameters paramPool) {
        OntologyActionRule rule = requireRule();
        String linkTypeId = resolveLinkTypeId(this.linkTypeReference, rule);
        LinkDefinition definition = loadDefinition(domain, rule);
        String sourceParam = sourceRidParamName(rule);
        String targetParam = targetRidParamName(rule);

        Set<String> parameterIds = paramPool == null || paramPool.parameters == null
                ? Set.of()
                : paramPool.parameters.stream()
                .map(ActionParameterConfig::identityValue)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        List<String> missing = new ArrayList<>();
        if (!parameterIds.contains(sourceParam)) {
            missing.add(sourceParam);
        }
        if (!parameterIds.contains(targetParam)) {
            missing.add(targetParam);
        }
        if (!missing.isEmpty()) {
            throw new IllegalStateException("Action 参数池缺少链接参数：" + missing
                    + "，请先在 Action 详情页添加对应参数");
        }

        JSONObject result = new JSONObject();
        result.put("linkTypeName", linkTypeId);
        result.put("relationshipType", definition.relationshipType().name());
        result.put("sourceObjectType", definition.source().objectType());
        result.put("sourceRidFieldName", sourceParam);
        result.put("targetObjectType", definition.target().objectType());
        result.put("targetRidFieldName", targetParam);
        result.put("targetDisplayProperty", resolveDisplayProperty(definition.target().ontologyObjectType()));
        return result;
    }

    /**
     * 目标对象选择器的候选行（{@code resolveLinkTargets} 分支的实现）。
     *
     * <p>这是原 {@code WorkshopOntologyService#queryObjectSet} 的最后一块活逻辑：按
     * <b>objectType</b>（而非对象集变量名）取一批行给下拉当候选。参数池在这里只用于
     * {@link #resolveLinkMetadata} 的前置校验（缺 RID 参数时前端本来就不会走到这一步）。
     *
     * <p>⚠️ <b>必须显式用 {@link Ontology#loadObjectTypeDetail(String, String)}</b>，不能借
     * {@code ObjectSetDefinitionConfig#loadObjectTypeDetail()}：后者靠
     * {@code OntologyPluginMeta.createPluginMeta()} 读线程局部上下文，而 Action 的
     * {@code httpProcess} 里线程局部挂的是 <b>Action</b> 的 meta，不是对象集变量的。</p>
     *
     * <p>取全属性而不是只取展示列：前端可能按 {@code targetDisplayProperty} 之外的信息
     * 判断显示文本（且该属性可能为空），少取的列会让下拉整片空白。
     *
     * @param domain    本体域
     * @param paramPool Action 参数池（对应 {@code resolveLinkMetadata} 的前置校验）
     * @param limit     期望行数；{@code < 1} 走 {@link ObjectSetRowQuery#DEFAULT_MAX_ROWS}
     * @return {@code {rows: [{rid, label}], truncated}}
     */
    public JSONObject resolveTargetOptions(String domain, ActionParameters paramPool, int limit) {
        JSONObject linkMeta = resolveLinkMetadata(domain, paramPool);
        String targetObjectTypeName = linkMeta.getString("targetObjectType");
        String displayProperty = linkMeta.getString("targetDisplayProperty");

        OntologyObjectType objectType = Ontology.loadObjectTypeDetail(domain, targetObjectTypeName);
        if (objectType == null) {
            throw new IllegalStateException("object type not found: '" + targetObjectTypeName
                    + "' (ontology:" + domain + ")");
        }
        ObjectTypeBinding binding = objectType.getDataSourceBinding();
        if (binding == null || !binding.hasBound()) {
            throw new IllegalStateException("objectType:" + objectType.getName() + " has not bind dataSource");
        }
        String identityProp = objectType.hasDisablePK()
                ? null : objectType.getPk().map(OntologyProperty::getName).orElse(null);

        int maxRows = ObjectSetRowQuery.clampMaxRows(limit);
        List<RowMap> rows = ObjectSetRowQuery.fetch(binding, identityProp,
                ObjectSetRowQuery.allColNames(objectType.getCols()), maxRows);

        com.alibaba.fastjson.JSONArray targetRows = new com.alibaba.fastjson.JSONArray();
        for (RowMap row : rows) {
            Object rid = identityProp == null ? null : row.get(identityProp);
            if (rid == null) {
                // 没有主键的对象类型在这里组不出可用候选：目标 RID 是链接的唯一定位手段，
                // 给一个 rid 为空的行只会让用户选中后提交失败。前端仍可手填 RID。
                continue;
            }
            JSONObject target = new JSONObject();
            target.put("rid", rid);
            Object display = displayProperty == null ? null : row.get(displayProperty);
            // label 缺失时回落 rid：下拉里至少还能认出是哪一行
            target.put("label", display == null || String.valueOf(display).isBlank()
                    ? String.valueOf(rid) : String.valueOf(display));
            targetRows.add(target);
        }

        JSONObject result = new JSONObject();
        result.put("rows", targetRows);
        // 取满上限即视为可能还有更多（服务端不做 count：这是候选下拉，不是分页列表）
        result.put("truncated", rows.size() >= maxRows);
        return result;
    }

    /**
     * 目标对象选择器的展示列：优先常见名称字段，其次任意 STRING 属性，最后主键。
     */
    private static String resolveDisplayProperty(OntologyObjectType objectType) {
        List<OntologyProperty> cols = objectType.getCols();
        List<String> preferred = List.of("name", "title", "displayname", "display_name", "label", "code");
        for (String candidate : preferred) {
            for (OntologyProperty col : cols) {
                if (candidate.equalsIgnoreCase(col.getName())) {
                    return col.getName();
                }
            }
        }
        for (OntologyProperty col : cols) {
            try {
                if (col.parseOntologyType() == OntologyType.STRING) {
                    return col.getName();
                }
            } catch (Exception ignored) {
                // 单个属性的类型解析失败不影响选择器；继续找下一个
            }
        }
        if (objectType.hasDisablePK()) {
            return null;
        }
        return objectType.getPk().map(OntologyProperty::getName).orElse(null);
    }

    /**
     * 配置参数池时，为链接 Action 自动提供 sourceRid / targetRid 两个对象引用参数。
     */
    @Override
    public List<Pair<Option, ActionParameterConfig>> getEnumableCandidateSet(ActionParameters actionParams) {
        OntologyActionRule rule = getRule();
        if (rule == null) {
            return List.of();
        }
        try {
            resolveLinkTypeId(this.linkTypeReference, rule);
        } catch (IllegalStateException e) {
            // 还在配置链接类型，暂不提供候选
            return List.of();
        }
        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta();
        LinkDefinition definition = loadDefinition(meta.getDomain(), rule);
        String sourceParam = sourceRidParamName(rule);
        String targetParam = targetRidParamName(rule);

        Set<String> selected = actionParams == null || actionParams.parameters == null
                ? Set.of()
                : actionParams.parameters.stream()
                .map(ActionParameterConfig::identityValue)
                .collect(Collectors.toSet());

        List<Pair<Option, ActionParameterConfig>> result = Lists.newArrayList();
        result.add(Pair.of(
                new Option(sourceParam).setChecked(selected.contains(sourceParam)),
                createObjectRefParam(sourceParam, "源对象 RID", 0, definition.source().objectType())));
        result.add(Pair.of(
                new Option(targetParam).setChecked(selected.contains(targetParam)),
                createObjectRefParam(targetParam, "目标对象 RID", 1, definition.target().objectType())));
        return result;
    }

    private static ActionParameterConfig createObjectRefParam(String parameterId, String displayName,
                                                              int order, String objectTypeId) {
        ActionParameterConfig config = new ActionParameterConfig();
        config.parameterId = parameterId;
        config.displayName = displayName;
        config.order = order;
        config.hidden = Boolean.FALSE;
        ObjectReferenceDataType dataType = new ObjectReferenceDataType();
        dataType.objectTypeId = objectTypeId;
        config.dataType = dataType;
        return config;
    }

    /**
     * 链接类型下拉选项。与 {@code LinkReference.getObjectTypeOpts()} 一样从线程局部取 ontology domain。
     * 单个 linker 配置损坏时跳过，避免整个下拉不可用。
     */
    public static List<OptionWithEndType> getLinkTypeOpts() {
        IPluginContext pluginContext = IPluginContext.getThreadLocalInstance();
        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(pluginContext.getContext());
        List<OptionWithEndType> opts = Lists.newArrayList();
        for (OntologyLinker linker : Ontology.loadAllLinkers(meta.getDomain())) {
            //try {
            String linkTypeId = linker.identityValue();
            OptionWithEndType opt = new OptionWithEndType(linkTypeId, linkTypeId, IEndTypeGetter.EndType.Link);
            opt.setDescription(describeLinker(meta.getDomain(), linker));
            opts.add(opt);
            //} catch (Exception e) {
            // 不要吃掉异常！
            // 该 linker 的 steps 不完整，identityValue / getLinkResourcesStep 都会抛；
            // 引用了它也无法执行，故不出现在下拉里
            //}
        }
        return opts;
    }

    private static String describeLinker(String domain, OntologyLinker linker) {
        try {
            return LinkDefinition.resolve(domain, linker.getLinkResourcesStep()).describe();
        } catch (Exception e) {
            return "链接类型配置不完整：" + (e.getMessage() == null ? e.getClass().getName() : e.getMessage());
        }
    }

    @Override
    public RuleGroup getRuleGroup() {
        return RuleGroup.ONTOLOGY_LINK;
    }

    @Override
    public List<RuleType> getAllowedRuleTypes() {
        return List.of(
                RuleType.CREATE_LINK,
                RuleType.DELETE_LINK
        );
    }

    @Override
    public OntologyActionRule getRule() {
        return linkRule;
    }

    /**
     * 链接的物理落表描述。
     *
     * <p>{@code source}/{@code target} 的 {@link TableRef#pk()} 用来按 RID 定位对象行；
     * {@code sourceField}/{@code targetField} 是该行上参与链接值的列。二者可能不同
     * （例如 JoinTableDataset 允许用非主键的唯一列做连接）。
     *
     * @param join            FK 类型为 null，其余为连接表
     * @param joinSourceField 连接表上存源端值的列
     * @param joinTargetField 连接表上存目标端值的列
     * @param cardinality     仅 FK 类型有
     */
    public record LinkDefinition(RelationshipType relationshipType,
                                 TableRef source, String sourceField,
                                 TableRef target, String targetField,
                                 TableRef join, String joinSourceField, String joinTargetField,
                                 Cardinality cardinality) {

        public String describe() {
            String base = source.objectType() + "." + sourceField + " ↔ "
                    + target.objectType() + "." + targetField;
            return join == null ? base : base + "（连接表：" + join.objectType() + "）";
        }

        public static LinkDefinition resolve(String domain, LinkResources resources) {
            Objects.requireNonNull(resources, "link resources can not be null");
            RelationshipType relationshipType = resolveRelationshipType(resources);
            return switch (relationshipType) {
                case ObjectTypeForeignKeys ->
                        resolveForeignKeys(domain, (RelationshipTypeObjectTypeForeignKeys) resources);
                case JoinTableDataset -> resolveJoinTableDataset(domain, (RelationshipTypeJoinTableDataset) resources);
                case BackingObjectType ->
                        resolveBackingObjectType(domain, (RelationshipTypeBackingObjectType) resources);
            };
        }

        private static RelationshipType resolveRelationshipType(LinkResources resources) {
            if (!(resources.getDescriptor() instanceof LinkResources.BasicLinkResourceDesc desc)) {
                String actual = resources.getDescriptor() == null
                        ? "null" : resources.getDescriptor().getClass().getName();
                throw new IllegalStateException("link resources descriptor must be "
                        + LinkResources.BasicLinkResourceDesc.class.getName() + " but actual is " + actual);
            }
            return desc.getRelationShipType();
        }

        private static LinkDefinition resolveForeignKeys(String domain, RelationshipTypeObjectTypeForeignKeys fk) {
            if (fk.left == null || fk.right == null) {
                throw new IllegalStateException("foreign-key link must define both left and right");
            }
            TableRef source = resolveTable(domain, fk.left.getObjectType(), true, "left");
            TableRef target = resolveTable(domain, fk.right.getObjectType(), true, "right");
            Cardinality cardinality = StringUtils.isBlank(fk.cardinality)
                    ? null : Cardinality.valueOf(fk.cardinality.trim());
            return new LinkDefinition(RelationshipType.ObjectTypeForeignKeys,
                    source, requireText(fk.left.targetField, "left.targetField"),
                    target, requireText(fk.right.targetField, "right.targetField"),
                    null, null, null, cardinality);
        }

        private static LinkDefinition resolveJoinTableDataset(String domain, RelationshipTypeJoinTableDataset jt) {
            if (jt.left == null || jt.right == null) {
                throw new IllegalStateException("join-table link must define both left and right");
            }
            if (!(jt.join instanceof JoinReference join)) {
                throw new IllegalStateException("join must be type of " + JoinReference.class.getName());
            }
            TableRef source = resolveTable(domain, jt.left.getObjectType(), true, "left");
            TableRef target = resolveTable(domain, jt.right.getObjectType(), true, "right");
            TableRef joinTable = resolveTable(domain, join.getObjectType(), false, "join");
            return new LinkDefinition(RelationshipType.JoinTableDataset,
                    source, requireText(jt.left.targetField, "left.targetField"),
                    target, requireText(jt.right.targetField, "right.targetField"),
                    joinTable, requireText(join.targetField, "join.targetField"),
                    requireText(join.rightTargetField, "join.rightTargetField"), null);
        }

        private static LinkDefinition resolveBackingObjectType(String domain, RelationshipTypeBackingObjectType bo) {
            if (!(bo.joinObjectType instanceof JoinReference join)) {
                throw new IllegalStateException("joinObjectType must be type of " + JoinReference.class.getName());
            }
            TableRef source = resolveTable(domain, requireText(bo.leftObjectType, "leftObjectType"), true, "left");
            TableRef target = resolveTable(domain, requireText(bo.rightObjectType, "rightObjectType"), true, "right");
            TableRef joinTable = resolveTable(domain, join.getObjectType(), false, "join");
            // BackingObjectType 的两端连接值固定为左右对象的 PK（与 getLinks() 的 inferPk 一致），
            // 但这里用显式 domain 推断，不依赖线程局部上下文
            return new LinkDefinition(RelationshipType.BackingObjectType,
                    source, source.pk(), target, target.pk(),
                    joinTable, requireText(join.targetField, "join.targetField"),
                    requireText(join.rightTargetField, "join.rightTargetField"), null);
        }

        static TableRef resolveTable(String domain, String objectTypeName, boolean requirePk, String endLabel) {
            String otName = requireText(objectTypeName, endLabel + ".objectType");
            OntologyObjectType objectType = Ontology.loadObjectTypeDetail(domain, otName);
            if (objectType == null) {
                throw new IllegalStateException("object type not found: '" + otName
                        + "' (ontology:" + domain + ")");
            }
            ObjectTypeBinding binding = objectType.getDataSourceBinding();
            if (binding == null || !binding.hasBound()) {
                throw new IllegalStateException("object type '" + otName + "' has not bind dataSource");
            }
            String physicalTable = binding instanceof DataSourceBinding dataSourceBinding
                    ? dataSourceBinding.resolvePhysicalTableName(otName) : otName;
            String pk = null;
            if (requirePk) {
                if (objectType.hasDisablePK()) {
                    throw new IllegalStateException("object type '" + otName + "' has disabled PK");
                }
                pk = objectType.getPk().map(OntologyProperty::getName)
                        .orElseThrow(() -> new IllegalStateException(
                                "object type '" + otName + "' has no PK column"));
            }
            return new TableRef(otName, objectType, binding.getDataSource(), physicalTable, pk);
        }
    }

    /**
     * 一张物理表的定位信息；{@code pk} 仅在需要按 RID 定位行时非空（join 表不需要）。
     */
    public record TableRef(String objectType, OntologyObjectType ontologyObjectType,
                           DataSourceFactory dataSource, String physicalTable, String pk) {
    }

    private static String requireText(String value, String field) {
        if (StringUtils.isBlank(value)) {
            throw new IllegalStateException(field + " can not be empty");
        }
        return value.trim();
    }

    @TISExtension
    public static class DefaultDescriptor extends BaseActionTypeDescriptor {

        public DefaultDescriptor() {
            super();
            // 选中链接类型后，两个 RID 参数名的候选分别来自链接两端对象类型的属性：
            // 两端通常不是同一个对象类型，所以不能广播 render，必须逐字段渲染。
            // toField 数组必须字典序：Descriptor#getValueChangeFromFieldKeys 用 Arrays.binarySearch 查找。
            this.valueChangePipe(KEY_LINK_TYPE_REFERENCE, KEY_PIPE_SOURCE_RID_PARAM, KEY_PIPE_TARGET_RID_PARAM)
                    .render(KEY_PIPE_SOURCE_RID_PARAM, (meta, params) ->
                            colOptsOf(meta, params, LinkDefinition::source))
                    .render(KEY_PIPE_TARGET_RID_PARAM, (meta, params) ->
                            colOptsOf(meta, params, LinkDefinition::target));

            // linkTypeReference SELECTABLE 字段：下拉候选与「新增链接类型」creator 均惰性构建，
            // descriptor 构造期（单测直接 new、插件扫描期）零重逻辑，表单元数据下发时才触发求值。
            // creator 的「配置」hyperlink 跳到当前本体域的新增链接类型向导（含 Linker 的 CandidatePlugin），
            // 与 valueType / sharedPropRef / objectType 三个现网注册同构
            this.registerSelectOptions(KEY_LINK_TYPE_REFERENCE, PluginExtraProps.FieldRefConfig.lazy(
                    () -> Ontology.createOntologyEntryCreator(Ontology.OntologyEnum.Linker //
                            , DefaultOntologyLinker.DefaultDesc.KEY_DISPLAY_NAME_LINK_TYPE),
                    LinkActionType::getLinkTypeOpts));
        }

        private static List<? extends IdentityName> colOptsOf(UploadPluginMeta meta, IParamGetter params,
                                                              Function<LinkDefinition, TableRef> end) {
            String linkType = params.getString(KEY_LINK_TYPE_REFERENCE);
            if (StringUtils.isEmpty(linkType)) {
                return List.of();
            }
            LinkDefinition definition = loadDefinitionByLinkType(
                    OntologyPluginMeta.createPluginMeta(meta).getDomain(), linkType);
            return end.apply(definition).ontologyObjectType().getColOpts();
        }

        @Override
        public RuleGroup getRuleGroup() {
            return RuleGroup.ONTOLOGY_LINK;
        }

//        @Override
//        public String getDisplayName() {
//            return "Link";
//        }
    }
}
