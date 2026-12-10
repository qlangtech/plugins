package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationNotSupportedException;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationResult;
import com.qlangtech.tis.plugin.ontology.aggregation.GroupKey;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ChartPieWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.AbstractSeriesAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.AverageAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.CountAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.MaxAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.MinAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.SumAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.ApproxUniqueCountAggregation;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 饼图 {@code get_data} 的取数与响应装配（{@link ChartPieWidget} 的服务端大脑），
 * 对标 Palantir Pie Chart 的「Group by + Aggregation」语义：
 * 一次 {@code GROUP BY 分组属性} 的聚合在数据库端完成，每个分组值一个扇区。
 *
 * <h3>查询形状</h3>
 * 单分组键（{@code c0} = 分组属性取值）+ 单度量（{@code m0} = 聚合值）——单 metric 无槽位
 * 歧义，响应不带 meta（pivot 的 metrics meta 教训源于多度量「配置下标 ≠ m 别名下标」，
 * 饼图恒 m0）。空分组（c0 为 null）跳过 —— 分组值缺失的记录画不成扇区，是数据缺口
 * （口径同 chartxy 的 resolveXKey）。结果按 m0 降序（饼图可读性惯例，Palantir 默认行为）。
 *
 * <h3>聚合方式多态</h3>
 * 直接复用 chartxy 的 {@link AbstractSeriesAggregation} 六实现 —— 宿主字段挂在
 * {@code ChartPieWidget.aggregation}，property 候选由宿主级联管道
 * {@code valueChangePipe(dataSourceVar, "aggregation.property")} 供给。
 * func 映射与数值归一自持小函数副本，不放宽 chartxy 包内 static 可见面
 * （chartxy 是「图表大脑」，不因饼图开洞）。
 *
 * <p>聚合相关的纯函数（{@link #buildCriteria} / {@link #assemble} / {@link #normalizeMetric}）
 * 是包内可见的：单测不碰数据库直接驱动（先例 TestPivotDataProcessor）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class PieDataProcessor {

    /**
     * innerRadius 的合法区间（百分比）；95 封顶防全环不可见。
     */
    static final int INNER_RADIUS_MAX = 95;

    /**
     * 可以参与 SUM / AVG / MIN / MAX 的类型（口径同 chartxy / pivottable）。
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

    private PieDataProcessor() {
    }

    /**
     * 取数入口：校验配置 → 聚合查询 → 装配响应。
     */
    public static JSONObject process(IControlMsgHandler paramGetter, ChartPieWidget widget) {
        ObjectSetVariable objSetVar = WorkshopVariable.loadDetail(widget.dataSourceVar);
        Map<String, OntologyType> cols = indexCols(objSetVar.getColsMeta());

        requireCol(cols, widget.labelProperty, "labelProperty");

        AbstractSeriesAggregation aggregation = widget.aggregation;
        AggregationFunc func = toFunc(aggregation);
        String property = null;
        if (func != AggregationFunc.COUNT) {
            property = aggregation.property;
            if (StringUtils.isBlank(property)) {
                throw new IllegalStateException("ChartPie '" + widget.title + "' aggregation:"
                        + aggregation.getClass().getSimpleName() + " requires a metric property, but it is blank");
            }
            OntologyType metricType = requireCol(cols, property, "aggregation.property");
            checkMetricType(func, metricType);
        }
        if (widget.innerRadius != null
                && (widget.innerRadius < 0 || widget.innerRadius > INNER_RADIUS_MAX)) {
            throw new IllegalStateException("ChartPie '" + widget.title + "' innerRadius must be in [0,"
                    + INNER_RADIUS_MAX + "], but was:" + widget.innerRadius);
        }

        AggregationCriteria criteria = buildCriteria(widget.labelProperty, func, property);
        // 中继条件必须早于聚合；静态条件由 executeAggregation 内部施加
        ObjectTableWidget.DescriptorImpl.applyRuntimeFilters(paramGetter, objSetVar, criteria);
        try {
            AggregationResult result = objSetVar.executeAggregation(criteria);
            return assemble(result.rows(), result.truncated());
        } catch (AggregationNotSupportedException e) {
            // 不捕获、不回落内存聚合（pivot/chartxy 同一立场）：静默回落会让大表从
            // 「慢」变成「OOM」，还会掩盖「该方言还没接」这个事实
            throw new IllegalStateException("object set '" + widget.dataSourceVar
                    + "' does not support database side aggregation", e);
        }
    }

    // ==================================================================================
    // 以下为纯函数（包内可见供单测直构），不碰数据源、不碰变量
    // ==================================================================================

    /**
     * 组装聚合查询条件：单分组键（分组属性 → c0）+ 单度量（→ m0）。
     * 参与列先 {@code addTargetCol} 进白名单，{@code addGroupKey}/{@code addMetric} 才认它们。
     *
     * @param property 参与聚合的属性；COUNT 传 null（COUNT(*)）
     */
    static AggregationCriteria buildCriteria(String labelProperty, AggregationFunc func, String property) {
        AggregationCriteria criteria = new AggregationCriteria();
        criteria.addTargetCol(labelProperty);
        if (func != AggregationFunc.COUNT && StringUtils.isNotBlank(property)) {
            criteria.addTargetCol(property);
        }
        criteria.addGroupKey(GroupKey.rawColumn(labelProperty));
        criteria.addMetric(func, func == AggregationFunc.COUNT ? null : property);
        return criteria;
    }

    /**
     * 聚合行 → 响应行：空分组跳过（缺口语义）、m0 数值归一、按 m0 降序（饼图可读性惯例）。
     */
    static JSONObject assemble(List<RowMap> rows, boolean truncated) {
        List<JSONObject> list = new ArrayList<>(rows == null ? 0 : rows.size());
        for (RowMap row : rows) {
            Object group = row == null ? null : row.get(AggregationCriteria.GROUP_ALIAS);
            if (group == null) {
                continue;
            }
            JSONObject o = new JSONObject();
            o.put("c0", group);
            o.put("m0", normalizeMetric(row.get(AggregationCriteria.metricAlias(0))));
            list.add(o);
        }
        // m0 降序；null（该分组无值）排最后
        list.sort(Comparator.comparing(
                (JSONObject o) -> o.getDouble("m0"),
                Comparator.nullsLast(Comparator.reverseOrder())));
        JSONArray arr = new JSONArray();
        arr.addAll(list);
        JSONObject biz = new JSONObject();
        biz.put("rows", arr);
        biz.put("truncated", truncated);
        return biz;
    }

    /**
     * 数值归一（自持副本，逻辑同 chartxy 的 ChartXYDataProcessor#normalizeMetric）：
     * COUNT / APPROX_CARDINALITY → Long，SUM / AVG / MIN / MAX → Double；null 保留
     * （「该分组无值」是真实数据）。
     */
    static Object normalizeMetric(Object raw) {
        if (raw == null) {
            return null;
        }
        if (raw instanceof Number num) {
            return num.longValue() == num.doubleValue() ? (Object) num.longValue() : num.doubleValue();
        }
        return Double.parseDouble(String.valueOf(raw));
    }

    /**
     * 聚合实现 → 数据库聚合函数（自持副本，逻辑同 chartxy 的 AggregationPushdownPlanner#toFunc）。
     */
    static AggregationFunc toFunc(AbstractSeriesAggregation aggregation) {
        if (aggregation instanceof CountAggregation) {
            return AggregationFunc.COUNT;
        }
        if (aggregation instanceof SumAggregation) {
            return AggregationFunc.SUM;
        }
        if (aggregation instanceof AverageAggregation) {
            return AggregationFunc.AVG;
        }
        if (aggregation instanceof MinAggregation) {
            return AggregationFunc.MIN;
        }
        if (aggregation instanceof MaxAggregation) {
            return AggregationFunc.MAX;
        }
        if (aggregation instanceof ApproxUniqueCountAggregation) {
            return AggregationFunc.APPROX_CARDINALITY;
        }
        throw new IllegalStateException("illegal aggregation type:" + aggregation.getClass().getName());
    }

    private static void checkMetricType(AggregationFunc func, OntologyType metricType) {
        switch (func) {
            case SUM, AVG, MIN, MAX -> {
                if (!NUMERIC_TYPES.contains(metricType)) {
                    throw new IllegalStateException("aggregation:" + func
                            + " requires a numeric property, but property type is:" + metricType);
                }
            }
            case COUNT_DISTINCT, APPROX_CARDINALITY -> {
                if (NON_DISTINCT_TYPES.contains(metricType)) {
                    throw new IllegalStateException("aggregation:" + func
                            + " does not support property type:" + metricType);
                }
            }
            default -> {
                // COUNT 没有度量列
            }
        }
    }

    /**
     * 列必须同时满足「正则合法」与「本体里真的存在」（口径同 chartxy / pivottable）。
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
