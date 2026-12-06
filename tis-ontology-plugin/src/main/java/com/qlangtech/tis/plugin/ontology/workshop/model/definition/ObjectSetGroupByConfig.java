package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.aggregation.GroupKey;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.objtype.DefaultOntologyProperty;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;
import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 对象集合分组定义（GROUP BY 行集）
 * 变量值 = 对上游对象集按单列分组、做多列别名化聚合后的行集，语义等价 SQL：
 * <pre>
 *   select groupCol, aggType1(aggCol1) as alias1, aggType2(aggCol2) as alias2
 *   from &lt;上游对象集物理表&gt; group by groupCol
 * </pre>
 * 绑定 {@code VariableType.OBJECT_SET}（登记见
 * {@code VariableDefinitionConfig#TYPE_DEFINITIONS} OBJECT_SET 行），消费走表格类 widget
 * （ObjectTable / ObjectList / ObjectDropdown）的 {@code get_data} —— 取数分派在
 * {@code ObjectSetVariable} 的 group-by 分支，本类只负责「配置 + 构造
 * {@link AggregationCriteria} + 合成 schema」。
 *
 * <h3>groupCol 可空：全表标量聚合</h3>
 * {@link #groupCol} 留空 = 无 GROUP BY 的全表聚合（{@code select agg1(c1), agg2(c2) from t}），
 * 结果恒一行 —— {@link AggregationCriteria} 原生支持的「空分组键 + 指标」形态。
 * 反之 metrics 为空 = 「按分组键去重」（{@code select distinct groupCol}）。
 * <b>两者同时为空</b>会渲染成 {@code select from t}，保存期校验拒绝
 * （{@code DefaultDescriptor#validateAll}）。
 *
 * <h3>与单值算子的分工</h3>
 * {@link ObjectSetAggregationConfig} 是 NUMERIC 单值（聚合结果是一个数）；本类产出的是
 * OBJECT_SET 行集（每行 = 分组值 + 各指标别名值）。两者值语义、变量类型矩阵、消费路径都
 * 不同，刻意不合并成一个「双形态」类。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/6
 */
public class ObjectSetGroupByConfig extends VariableDefinitionConfig {

    private static final Logger logger = LoggerFactory.getLogger(ObjectSetGroupByConfig.class);

    public static final String KEY_OBJECT_SET_VARIABLE_ID = "objectSetVariableId";
    public static final String KEY_GROUP_COL = "groupCol";
    public static final String KEY_METRICS = "metrics";
    /** 指标行里的聚合属性字段名，级联落点写成 {@code "metrics[].aggCol"}（{@code []} 见 ObjectSetDefinitionConfig 的说明） */
    public static final String KEY_AGG_COL = GroupMetricConfig.KEY_AGG_COL;

    /** 被分组、被聚合的上游对象集变量（候选只列「对象集合定义」型，保证其物理表必可解析） */
    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String objectSetVariableId;

    /**
     * 分组列（单列）。<b>可空</b>：留空 = 无 GROUP BY 的全表标量聚合（见类注释）。
     * 候选由级联管道随 {@link #objectSetVariableId} 供给。
     */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE)
    public String groupCol;

    /**
     * 聚合指标列表。刻意不加 {@code require}：metrics 为空 + groupCol 非空 = 按分组键去重
     * （{@link AggregationCriteria} 合法形态）；空 + groupCol 也空才非法（validateAll 拦）。
     */
    @FormField(ordinal = 2, desClazz = GroupMetricConfig.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<GroupMetricConfig> metrics = new ArrayList<>();

    /**
     * {@link #metrics} 的 null-safe 视图：实例从 XML 反序列化（XStream 不走字段初值、不走构造器），
     * 落盘早于本字段的配置里它就是 null（先例 {@code ObjectSetDefinitionConfig#resolveFilterCriteria}）。
     */
    public List<GroupMetricConfig> resolveMetrics() {
        return this.metrics == null ? Collections.emptyList() : this.metrics;
    }

    /**
     * 解析上游对象集变量（{@code WorkshopVariable.loadDetail} 按名直载，不过 module）。
     *
     * @throws IllegalStateException 未选上游 / 变量不存在 / 不是 OBJECT_SET 类型变量
     */
    public ObjectSetVariable loadUpstreamVariable() {
        String upstreamName = StringUtils.trimToNull(this.objectSetVariableId);
        if (upstreamName == null) {
            throw new IllegalStateException("objectSetVariableId is blank, can not resolve upstream object set variable");
        }
        WorkshopVariable upstream = WorkshopVariable.loadDetail(upstreamName);
        if (!(upstream instanceof ObjectSetVariable objSetVar)) {
            throw new IllegalStateException("variable:'" + upstreamName + "' is not an OBJECT_SET variable, impl:"
                    + (upstream == null ? "null(variable not found)" : upstream.getClass().getName()));
        }
        return objSetVar;
    }

    /**
     * 上游对象的定义配置（group-by 只聚合「对象集合定义」型上游 —— 只有它能把 objectType
     * 解析成物理表；候选谓词 {@code WidgetOptionHelper#getObjectSetSourceVariableOptions}
     * 在表单层已保证，这里兜脏数据）。
     */
    public ObjectSetDefinitionConfig loadUpstreamDefinition() {
        ObjectSetVariable upstream = loadUpstreamVariable();
        if (!(upstream.getDefinitionConfig() instanceof ObjectSetDefinitionConfig objSetCfg)) {
            throw new IllegalStateException("upstream object set variable:'" + this.objectSetVariableId
                    + "' is not defined by 'ObjectSet Definition', can not resolve its physical table;"
                    + " group-by definition only aggregates over ObjectSet Definition variables.");
        }
        return objSetCfg;
    }

    /** 上游对象类型的属性名集合 —— 运行时过滤列的白名单口径（消费方 {@code ObjectSetVariable#applyRuntimeFilters}） */
    public Set<String> resolveUpstreamColNames() {
        return loadUpstreamDefinition().getColsMeta().stream()
                .map(OntologyProperty::getName).collect(Collectors.toSet());
    }

    /**
     * 构造数据库端聚合下推条件（纯函数，可单测）：单列分组键 + 按配置行序的多指标。
     *
     * <p>count 行传 {@code property=null}（{@code AggregationCriteria.Metric} 构造期强制），
     * 配了 aggCol 也忽略；空 {@link #groupCol} 跳过分组键（全表标量聚合形态）；
     * includeNullGroups / maxGroups 保持默认（空值分组被 {@code (c0) IS NOT NULL} 挡掉、
     * 上限 5 万组）。
     *
     * @throws IllegalStateException groupCol 与指标双空（{@code select from t}，保存期校验漏网的兜底）
     */
    public AggregationCriteria buildAggregationCriteria() {
        AggregationCriteria agg = new AggregationCriteria();
        String groupCol = StringUtils.trimToNull(this.groupCol);
        if (groupCol != null) {
            agg.addTargetCol(groupCol);
            agg.addGroupKey(GroupKey.rawColumn(groupCol));
        }
        for (GroupMetricConfig metric : resolveMetrics()) {
            if (metric == null || metric.aggregationType == null) {
                // XStream 不走构造器，行内枚举可能缺（坏行作废而不是让整次取数 500）
                logger.warn("object set group-by definition has an invalid metric row (null or missing aggregationType)"
                        + ", skipped, alias:" + (metric == null ? null : metric.alias));
                continue;
            }
            if (metric.isCount()) {
                agg.addMetric(AggregationFunc.COUNT, null);
            } else {
                String aggCol = metric.metricProperty();
                if (aggCol == null) {
                    throw new IllegalStateException("metric row '" + metric.alias
                            + "' aggregationType:" + metric.aggregationType + " requires a non-blank aggCol");
                }
                agg.addTargetCol(aggCol);
                agg.addMetric(metric.toAggregationFunc(), aggCol);
            }
        }
        if (groupCol == null && agg.getMetrics().isEmpty()) {
            throw new IllegalStateException("groupCol is blank and no metric configured:"
                    + " nothing to select, configure groupCol or at least one metric");
        }
        return agg;
    }

    /**
     * 结果行集的合成 schema：分组列（复用上游属性实例）+ 各指标别名列。供
     * {@code ObjectSetVariable#getColsMeta} 分派与渲染候选
     * （{@code WidgetOptionHelper#getObjectPropertyMetas} 的 catch 降级链）。
     *
     * <p><b>保持抛</b>而非静默空：取数路径（表格 get_data 的 targetCols）需要一个可执行的
     * 错误，静默空列会让那边表现成「查了但没有列」。
     *
     * @throws IllegalStateException 上游不可解析 / groupCol 或 min/max 的 aggCol 不在上游属性清单
     */
    public List<OntologyProperty> getColsMeta() {
        List<OntologyProperty> upstreamCols = loadUpstreamDefinition().getColsMeta();
        List<OntologyProperty> cols = new ArrayList<>();
        String groupCol = StringUtils.trimToNull(this.groupCol);
        if (groupCol != null) {
            // 分组列直接复用上游属性实例：保留其类型/描述/主键标记等元数据
            cols.add(requireUpstreamCol(upstreamCols, groupCol, "groupCol", this.objectSetVariableId));
        }
        for (GroupMetricConfig metric : resolveMetrics()) {
            if (metric == null || metric.aggregationType == null) {
                continue;
            }
            cols.add(new DefaultOntologyProperty(StringUtils.trimToEmpty(metric.alias), false, true,
                    metric.aggregationType.name() + "(" + StringUtils.trimToEmpty(metric.aggCol) + ")",
                    resolveMetricType(metric, upstreamCols, this.objectSetVariableId)));
        }
        return cols;
    }

    /** 指标列的 OntologyType 推导（穷尽 switch、无 default：枚举加常量时编译报错强制跟进） */
    private static OntologyType resolveMetricType(GroupMetricConfig metric, List<OntologyProperty> upstreamCols,
                                                  String upstreamVarName) {
        return switch (metric.aggregationType) {
            // COUNT / 近似基数是整数量（bigint 口径）
            case count, approx_unique -> OntologyType.LONG;
            // SUM / AVG 不保原列精度，一律浮点
            case sum, average -> OntologyType.DOUBLE;
            // MIN/MAX 保留源属性的类型域（日期列的 min/max 还是日期）
            case min, max -> requireUpstreamCol(upstreamCols, metric.metricProperty(), "aggCol", upstreamVarName)
                    .parseOntologyType();
        };
    }

    private static OntologyProperty requireUpstreamCol(List<OntologyProperty> upstreamCols, String name,
                                                       String what, String upstreamVarName) {
        for (OntologyProperty col : upstreamCols) {
            if (col != null && name.equals(col.getName())) {
                return col;
            }
        }
        throw new IllegalStateException(what + ":'" + name + "' does not exist in upstream object set variable:'"
                + StringUtils.trimToEmpty(upstreamVarName) + "', cols:"
                + upstreamCols.stream().map(OntologyProperty::getName).collect(Collectors.toList()));
    }

    /**
     * 指标行级校验（保存期 {@code DefaultDescriptor#validateAll} 与单测共用的纯函数）：
     * <ol>
     *   <li>alias 空白（格式本身由 {@code Validator.identity} 在表单层拦，这里兜直接构造的实例）；</li>
     *   <li>alias 重复 —— identity 同值在 type-13 线格式里静默覆盖行；</li>
     *   <li>非 count 行 aggCol 空白（count 行留空合法，配了也忽略）；</li>
     *   <li>{@code (aggregationType, aggCol)} 重复 —— {@link AggregationCriteria#addMetric} 按
     *       (func,property) 去重，双别名会共占一个 {@code m{i}} 槽位（同值）。</li>
     * </ol>
     *
     * @return 错误列表；全通过为空列表
     */
    public static List<String> validateMetricRows(List<GroupMetricConfig> rows) {
        List<String> errors = new ArrayList<>();
        if (rows == null || rows.isEmpty()) {
            return errors;
        }
        Set<String> aliases = new HashSet<>();
        Set<String> funcCols = new HashSet<>();
        for (GroupMetricConfig metric : rows) {
            if (metric == null) {
                continue;
            }
            String alias = StringUtils.trimToNull(metric.alias);
            if (alias == null) {
                errors.add("metric row alias can not be blank");
                continue;
            }
            if (!aliases.add(alias)) {
                errors.add("duplicate metric alias:'" + alias + "'");
            }
            if (metric.aggregationType == null) {
                errors.add("metric row '" + alias + "' aggregationType is missing");
            }
            boolean count = metric.isCount();
            String aggCol = metric.metricProperty();
            if (!count && aggCol == null) {
                errors.add("metric row '" + alias + "' (" + metric.aggregationType + ") requires a non-blank aggCol");
            }
            if (metric.aggregationType != null) {
                String funcCol = metric.aggregationType.name() + "(" + StringUtils.trimToEmpty(aggCol) + ")";
                if (!funcCols.add(funcCol)) {
                    errors.add("duplicate metric " + funcCol + " (alias:'" + alias
                            + "'), one (aggregationType,aggCol) pair can only appear once");
                }
            }
        }
        return errors;
    }

    /** 行集不在构建期算、也不存在 variable_compute 端点：明细由各 widget 的 get_data 经
     * {@code ObjectSetVariable} 的 group-by 分支在服务端现取（GROUP BY 下推 + 别名重映射），
     * 口径同 {@link ObjectSetDefinitionConfig}。 */
    @Override
    public boolean isBackendComputed() {
        return false;
    }

    /** 三段：上游变量 / 分组列（空不输出）/ 指标折叠（{@code alias=func(aggCol)} 逗号分隔 + 截断） */
    @Override
    public StringBuffer getConfigDescription() {
        StringBuffer d = new StringBuffer("src:").append(literiaVal(this.objectSetVariableId));
        String groupCol = StringUtils.trimToNull(this.groupCol);
        if (groupCol != null) {
            d.append(",group:").append(groupCol);
        }
        List<String> metricDescs = new ArrayList<>();
        for (GroupMetricConfig metric : resolveMetrics()) {
            if (metric == null || metric.aggregationType == null) {
                continue;
            }
            metricDescs.add(StringUtils.trimToEmpty(metric.alias) + "=" + metric.aggregationType.name()
                    + "(" + StringUtils.trimToEmpty(metric.aggCol) + ")");
        }
        if (!metricDescs.isEmpty()) {
            d.append(",metrics:").append(StringUtils.abbreviate(String.join(",", metricDescs), 48));
        }
        return d;
    }

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
            // === objectSetVariableId：只列「对象集合定义」型上游（getObjectSetSourceVariableOptions
            // 的谓词保证其物理表必可解析；FieldRefConfig 构造零重逻辑、creator/选项惰性）===
            this.registerSelectOptions(KEY_OBJECT_SET_VARIABLE_ID, WidgetOptionHelper.getObjectSetSourceVariableOptions());

            // === groupCol：初始为空（未选上游变量时无候选），真实候选由级联管道供给 ===
            this.registerSelectOptions(KEY_GROUP_COL, Collections::emptyList);

            // === 级联管道：objectSetVariableId 变化 → 同时刷新 groupCol 与每行指标的 aggCol 候选 ===
            // 一条管道喂两个目标（先例 ChartLayer 一喂三）；"metrics[].aggCol" 的 [] 是「作用于列表
            // 每一行」的约定标记。⚠️ toField 数组消费方用 Arrays.binarySearch 查找，必须字典序：
            // "groupCol" < "metrics[].aggCol"（g < m）天然满足，调整字段名时勿破坏。
            this.valueChangePipe(KEY_OBJECT_SET_VARIABLE_ID, KEY_GROUP_COL, KEY_METRICS + "[]." + KEY_AGG_COL)
                    .render((pluginMeta, params) -> WidgetOptionHelper.getObjectPropertyOptions(
                            params.getString(KEY_OBJECT_SET_VARIABLE_ID),
                            OntologyPluginMeta.createPluginMeta(pluginMeta)));
        }

        @Override
        public String getDisplayName() {
            return "ObjectSet GroupBy";
        }

        @Override
        public String shortComment() {
            return "对象集分组";
        }

        @Override
        protected boolean validateAll(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            ObjectSetGroupByConfig config = postFormVals.newInstance();

            List<String> metricErrors = validateMetricRows(config.resolveMetrics());
            if (!metricErrors.isEmpty()) {
                msgHandler.addFieldError(context, KEY_METRICS, StringUtils.join(metricErrors, "; "));
                return false;
            }
            if (StringUtils.isBlank(config.groupCol) && config.resolveMetrics().isEmpty()) {
                msgHandler.addFieldError(context, KEY_GROUP_COL
                        , "分组列与指标列表不能同时为空（空分组列=全表聚合，需至少一个指标）");
                return false;
            }
            // 上游可解析时，把「列不存在」的取数期 500 提前到保存期；解析失败（未选上游/
            // 本体域上下文缺失）跳过 —— 不让保存被环境问题卡死
            try {
                List<OntologyProperty> upstreamCols = config.loadUpstreamDefinition().getColsMeta();
                List<String> missing = new ArrayList<>();
                String groupCol = StringUtils.trimToNull(config.groupCol);
                if (groupCol != null && !containsCol(upstreamCols, groupCol)) {
                    missing.add("groupCol:'" + groupCol + "'");
                }
                for (GroupMetricConfig metric : config.resolveMetrics()) {
                    if (metric == null || metric.isCount() || metric.aggregationType == null) {
                        continue;
                    }
                    String aggCol = metric.metricProperty();
                    if (aggCol != null && !containsCol(upstreamCols, aggCol)) {
                        missing.add("metrics['" + StringUtils.trimToEmpty(metric.alias) + "'].aggCol:'" + aggCol + "'");
                    }
                }
                if (!missing.isEmpty()) {
                    msgHandler.addFieldError(context, KEY_OBJECT_SET_VARIABLE_ID
                            , "列在上游对象集中不存在：" + String.join("; ", missing));
                    return false;
                }
            } catch (Exception e) {
                logger.warn("resolve upstream object set for group-by validation failed, skip col existence check", e);
            }
            return super.validateAll(msgHandler, context, postFormVals);
        }

        private static boolean containsCol(List<OntologyProperty> upstreamCols, String name) {
            for (OntologyProperty col : upstreamCols) {
                if (col != null && name.equals(col.getName())) {
                    return true;
                }
            }
            return false;
        }
    }
}
