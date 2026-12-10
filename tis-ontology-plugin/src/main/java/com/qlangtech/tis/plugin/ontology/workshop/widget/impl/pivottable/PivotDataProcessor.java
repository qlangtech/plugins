package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.pivottable;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationResult;
import com.qlangtech.tis.plugin.ontology.aggregation.GroupKey;
import com.qlangtech.tis.plugin.ontology.aggregation.TimeGranularity;
import com.qlangtech.tis.plugin.ontology.workshop.model.TemporalBucketing;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget.DescriptorImpl;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.PivotTableWidget;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 透视表 {@code get_data} 的取数与响应装配（{@link PivotTableWidget} 的服务端大脑）。
 *
 * <h3>查询编排</h3>
 * 主查询 {@code GROUP BY 行维度, 列维度}；开关打开时追加合计查询 —— 合计行 = 按列维度单键分组、
 * 合计列 = 按行维度单键分组、交叉合计（角格）= 空分组键标量聚合。三条合计查询与主查询以
 * <b>同一顺序</b> {@code addMetric}，指标去重规则相同（引擎按 {@code (func,property)} 去重），
 * 因此 {@code m0..mk} 别名跨查询对齐。每条查询都重新施加中继过滤条件
 * {@link DescriptorImpl#applyRuntimeFilters}（criteria 不共享，漏施加 = 「明细吃了过滤、
 * 合计没吃」的错位）；静态条件由 {@code executeAggregation} 内部施加。
 *
 * <h3>别名槽位与配置行的映射</h3>
 * 引擎对相同 {@code (func, property)} 去重共用槽位，所以<b>配置列表下标 ≠ m 别名下标</b>。
 * 响应里必须附 {@code metrics} 元数据数组（alias/name/title/func/property），前端列头渲染
 * 以它为准，绝不能按配置顺序猜 alias。
 *
 * <h3>时间分桶值还原</h3>
 * 时间维分组键的 SQL 返回对齐整数序号，这里统一转成人类可读标签
 * （{@link TemporalBucketing#label}），前端把标签当不透明类目字符串直显。
 *
 * <p>装配相关的纯函数（{@link #assemble} / {@link #metricMetas} / {@link #convertRows}）
 * 是包内可见的：单测不碰数据库直接驱动（先例 {@code ChartXYDataProcessor} + TestChartXYAggregation）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class PivotDataProcessor {

    /**
     * 可以参与 SUM / AVG / MIN / MAX 的类型（口径同 chartxy 的 AggregationPushdownPlanner）。
     */
    private static final Set<OntologyType> NUMERIC_TYPES = Set.of(
            OntologyType.INTEGER, OntologyType.SHORT, OntologyType.BYTE,
            OntologyType.LONG, OntologyType.FLOAT, OntologyType.DOUBLE, OntologyType.DECIMAL);

    /**
     * 不能做去重的类型：数组 / 向量 / 结构 / 地理 / 二进制既没有稳定的相等语义，
     * 各数据库的 DISTINCT 行为也不一致。
     */
    private static final Set<OntologyType> NON_DISTINCT_TYPES = Set.of(
            OntologyType.VECTOR, OntologyType.ARRAY, OntologyType.STRUCT,
            OntologyType.GEOPOINT, OntologyType.GEOSHAPE, OntologyType.MEDIA_REFERENCE);

    private PivotDataProcessor() {
    }

    /**
     * 取数入口：校验配置 → 主查询 + 合计查询 → 装配响应。
     */
    public static JSONObject process(IControlMsgHandler paramGetter, PivotTableWidget widget) {
        if (widget.metrics == null || widget.metrics.isEmpty()) {
            throw new IllegalStateException("Pivot Table '" + widget.title
                    + "': at least one metric must be configured (metrics is empty)");
        }
        ObjectSetVariable objSetVar = WorkshopVariable.loadDetail(widget.objectSetVar);
        Map<String, OntologyType> cols = indexCols(objSetVar.getColsMeta());

        // === 维度校验：列存在性 + 时间分桶只对日期/时间戳属性生效 ===
        OntologyType rowType = requireCol(cols, widget.rowProperty, "rowProperty");
        OntologyType columnType = requireCol(cols, widget.columnProperty, "columnProperty");
        checkTemporalDim(widget.rowProperty, rowType, widget.rowGranularity);
        checkTemporalDim(widget.columnProperty, columnType, widget.columnGranularity);

        // === 度量校验 ===
        for (PivotMetricConfig metric : widget.metrics) {
            AggregationFunc func = metric.toAggregationFunc();
            if (func == AggregationFunc.COUNT) {
                // COUNT 不接受 property（配置了也被忽略），无需校验
                continue;
            }
            if (StringUtils.isBlank(metric.property)) {
                throw new IllegalStateException("Pivot Table '" + widget.title + "' metric '" + metric.name
                        + "' aggregation:" + metric.aggregation + " requires a metric property, but it is blank");
            }
            OntologyType metricType = requireCol(cols, metric.property, "metrics[" + metric.name + "].property");
            checkMetricType(metric, func, metricType);
        }

        GroupKey rowKey = dimensionKey(widget.rowProperty, widget.rowGranularity, widget.rowGranularityUnits);
        GroupKey columnKey = dimensionKey(widget.columnProperty, widget.columnGranularity, widget.columnGranularityUnits);

        // === 主查询 ===
        AggregationCriteria main = buildCriteria(rowKey, columnKey, widget.metrics);
        // 中继条件必须早于聚合；静态条件由 executeAggregation 内部施加
        DescriptorImpl.applyRuntimeFilters(paramGetter, objSetVar, main);
        AggregationResult mainResult = objSetVar.executeAggregation(main);

        // === 合计查询（同一过滤集、同一指标顺序，别名与主查询对齐）===
        JSONObject totals = null;
        boolean wantRowTotals = Boolean.TRUE.equals(widget.rowTotals);
        boolean wantColumnTotals = Boolean.TRUE.equals(widget.columnTotals);
        if (wantRowTotals || wantColumnTotals) {
            totals = new JSONObject();
            if (wantRowTotals) {
                // 合计行：按列维度单键分组 —— 每个列值一行「全体行维度」的合计
                AggregationCriteria c = buildCriteria(columnKey, null, widget.metrics);
                DescriptorImpl.applyRuntimeFilters(paramGetter, objSetVar, c);
                totals.put("rows", convertRows(objSetVar.executeAggregation(c).rows(), columnKey, null));
            }
            if (wantColumnTotals) {
                // 合计列：按行维度单键分组 —— 每个行值一列「全体列维度」的合计
                AggregationCriteria c = buildCriteria(rowKey, null, widget.metrics);
                DescriptorImpl.applyRuntimeFilters(paramGetter, objSetVar, c);
                totals.put("columns", convertRows(objSetVar.executeAggregation(c).rows(), rowKey, null));
            }
            if (wantRowTotals && wantColumnTotals) {
                // 交叉合计（角格）：空分组键 + 指标 = 单行标量聚合（引擎现成形态）
                AggregationCriteria c = buildCriteria(null, null, widget.metrics);
                DescriptorImpl.applyRuntimeFilters(paramGetter, objSetVar, c);
                totals.put("grand", scalarRow(objSetVar.executeAggregation(c).rows()));
            }
        }

        return assemble(convertRows(mainResult.rows(), rowKey, columnKey), mainResult.truncated(),
                metricMetas(main, widget.metrics), axisMeta(rowKey), axisMeta(columnKey), totals);
    }

    // ==================================================================================
    // 以下为纯函数（包内可见供单测直构），不碰数据源、不碰变量
    // ==================================================================================

    /**
     * 响应装配。{@code totals} 为 null 表示未开启任何合计开关，对应键不下发。
     */
    static JSONObject assemble(JSONArray rows, boolean truncated, List<JSONObject> metricMetas,
                               JSONObject rowAxis, JSONObject columnAxis, JSONObject totals) {
        JSONObject biz = new JSONObject();
        biz.put("rows", rows);
        biz.put("metrics", metricMetas);
        biz.put("truncated", truncated);
        biz.put("rowAxis", rowAxis);
        biz.put("columnAxis", columnAxis);
        if (totals != null) {
            biz.put("totals", totals);
        }
        return biz;
    }

    /**
     * 聚合行 → 响应行：分组值做时间标签还原（{@link #dimValue}），指标值原样透传。
     *
     * @param key0 c0 的分组键（可为 null：标量查询没有分组键）
     * @param key1 c1 的分组键（可为 null：单键查询只有 c0）
     */
    static JSONArray convertRows(List<RowMap> rows, GroupKey key0, GroupKey key1) {
        JSONArray arr = new JSONArray();
        for (RowMap row : rows) {
            JSONObject o = new JSONObject();
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                String key = entry.getKey();
                if (AggregationCriteria.GROUP_ALIAS.equals(key)) {
                    o.put(key, dimValue(key0, entry.getValue()));
                } else if (AggregationCriteria.SEGMENT_ALIAS.equals(key)) {
                    o.put(key, dimValue(key1, entry.getValue()));
                } else {
                    // m0..mk 指标值原样透传（数值归一交给前端展示层）
                    o.put(key, entry.getValue());
                }
            }
            arr.add(o);
        }
        return arr;
    }

    /**
     * 空分组键标量查询的结果行（只有 m0..mk）。
     */
    static JSONObject scalarRow(List<RowMap> rows) {
        JSONObject o = new JSONObject();
        if (rows.isEmpty()) {
            return o;
        }
        for (Map.Entry<String, Object> entry : rows.get(0).entrySet()) {
            o.put(entry.getKey(), entry.getValue());
        }
        return o;
    }

    /**
     * 时间维分组值 → 标签；其余（含 null 键）原样返回。
     */
    static Object dimValue(GroupKey key, Object raw) {
        if (key != null && key.isTemporal() && raw instanceof Number num) {
            return TemporalBucketing.label(key.granularity(), key.unitValue(), num);
        }
        return raw;
    }

    /**
     * 度量元数据：按别名槽位归并（first-wins），产出顺序即槽位顺序。
     * 前端列头以此为准 —— 配置下标 ≠ 别名下标（引擎按 (func,property) 去重）。
     */
    static List<JSONObject> metricMetas(AggregationCriteria criteria, List<PivotMetricConfig> metrics) {
        Map<Integer, JSONObject> bySlot = new LinkedHashMap<>();
        for (PivotMetricConfig metric : metrics) {
            AggregationFunc func = metric.toAggregationFunc();
            String property = func == AggregationFunc.COUNT ? null : metric.property;
            int slot = criteria.metricIndex(func, property);
            if (!bySlot.containsKey(slot)) {
                JSONObject o = new JSONObject();
                o.put("alias", AggregationCriteria.metricAlias(slot));
                o.put("name", metric.name);
                o.put("title", metric.displayTitle());
                o.put("func", metric.aggregation.name());
                o.put("property", property);
                bySlot.put(slot, o);
            }
        }
        return new ArrayList<>(bySlot.values());
    }

    /**
     * 维度轴元数据：前端据此把选中单元格的标签还原成过滤条件（时间维转桶区间）。
     */
    static JSONObject axisMeta(GroupKey key) {
        JSONObject o = new JSONObject();
        o.put("property", key.column());
        if (key.isTemporal()) {
            o.put("granularity", key.granularity().name());
            o.put("unitValue", key.unitValue());
        }
        return o;
    }

    /**
     * 组装一条聚合查询条件。三个 key 均可为 null（交叉合计），非 null 的按序占 c0/c1；
     * 所有参与列先 {@code addTargetCol} 进白名单，{@code addGroupKey}/{@code addMetric} 才认它们。
     * 指标按配置顺序追加（count 传 null property），保证跨查询别名对齐。
     */
    static AggregationCriteria buildCriteria(GroupKey first, GroupKey second, List<PivotMetricConfig> metrics) {
        AggregationCriteria criteria = new AggregationCriteria();
        if (first != null) {
            criteria.addTargetCol(first.column());
        }
        if (second != null) {
            criteria.addTargetCol(second.column());
        }
        for (PivotMetricConfig metric : metrics) {
            if (metric.toAggregationFunc() != AggregationFunc.COUNT && StringUtils.isNotBlank(metric.property)) {
                criteria.addTargetCol(metric.property);
            }
        }
        if (first != null) {
            criteria.addGroupKey(first);
        }
        if (second != null) {
            criteria.addGroupKey(second);
        }
        for (PivotMetricConfig metric : metrics) {
            AggregationFunc func = metric.toAggregationFunc();
            criteria.addMetric(func, func == AggregationFunc.COUNT ? null : metric.property);
        }
        return criteria;
    }

    /**
     * 维度分组键：配了粒度走 {@link GroupKey#temporal}（unitValue 由引擎归一，null/&lt;1 → 1），
     * 否则按列值直接分组。
     */
    static GroupKey dimensionKey(String property, TimeGranularity granularity, Integer units) {
        return granularity == null
                ? GroupKey.rawColumn(property)
                : GroupKey.temporal(property, granularity, units);
    }

    private static void checkTemporalDim(String property, OntologyType type, TimeGranularity granularity) {
        if (granularity == null) {
            return;
        }
        if (type != OntologyType.DATE && type != OntologyType.TIMESTAMP) {
            throw new IllegalStateException("Pivot Table dimension '" + property + "' type:" + type
                    + " can not use temporal bucketing, only DATE/TIMESTAMP support it");
        }
        if (type == OntologyType.DATE
                && (granularity == TimeGranularity.HOUR
                || granularity == TimeGranularity.MINUTE
                || granularity == TimeGranularity.SECOND)) {
            throw new IllegalStateException("Pivot Table dimension '" + property
                    + "' is a DATE (no time part), granularity:" + granularity
                    + " would put every row into a single bucket; use TIMESTAMP or a coarser granularity");
        }
    }

    private static void checkMetricType(PivotMetricConfig metric, AggregationFunc func, OntologyType metricType) {
        switch (func) {
            case SUM, AVG, MIN, MAX -> {
                if (!NUMERIC_TYPES.contains(metricType)) {
                    throw new IllegalStateException("Pivot Table metric '" + metric.name + "' aggregation:" + func
                            + " requires a numeric property, but property:'" + metric.property
                            + "' type is:" + metricType);
                }
            }
            case COUNT_DISTINCT, APPROX_CARDINALITY -> {
                if (NON_DISTINCT_TYPES.contains(metricType)) {
                    throw new IllegalStateException("Pivot Table metric '" + metric.name + "' aggregation:" + func
                            + " does not support property type:" + metricType);
                }
            }
            default -> {
                // COUNT 没有度量列
            }
        }
    }

    /**
     * 列必须同时满足「正则合法」与「本体里真的存在」（口径同 AggregationPushdownPlanner#requireCol）。
     */
    private static OntologyType requireCol(Map<String, OntologyType> cols, String col, String what) {
        if (StringUtils.isBlank(col)) {
            throw new IllegalArgumentException(what + " can not be blank");
        }
        OntologyType type = cols.get(col);
        if (type == null) {
            throw new IllegalArgumentException(what + " column:'" + col
                    + "' does not exist in object set properties:" + cols.keySet());
        }
        return type;
    }

    private static Map<String, OntologyType> indexCols(List<OntologyProperty> colsMeta) {
        Map<String, OntologyType> cols = new LinkedHashMap<>();
        for (OntologyProperty prop : colsMeta) {
            cols.put(prop.getName(), prop.parseOntologyType());
        }
        return cols;
    }
}
