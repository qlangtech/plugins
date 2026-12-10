package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.ApproxUniqueCountAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.AverageAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.CountAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.MaxAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.MinAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.SumAggregation;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

/**
 * {@link PieDataProcessor} 的纯函数部分：条件组装、func 映射、数值归一、响应装配。
 *
 * <p>纯函数：不碰数据源、不碰变量、不碰请求上下文。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class TestPieDataProcessor {

    private static final String PROP_GROUP = "region";
    private static final String PROP_VALUE = "amount";

    // ------------------------------------------------------------------
    // toFunc：六实现映射
    // ------------------------------------------------------------------

    @Test
    public void aggregationImplMapsToPushdownFunc() {
        Assert.assertEquals(AggregationFunc.COUNT, PieDataProcessor.toFunc(new CountAggregation()));
        Assert.assertEquals(AggregationFunc.SUM, PieDataProcessor.toFunc(new SumAggregation()));
        Assert.assertEquals(AggregationFunc.AVG, PieDataProcessor.toFunc(new AverageAggregation()));
        Assert.assertEquals(AggregationFunc.MIN, PieDataProcessor.toFunc(new MinAggregation()));
        Assert.assertEquals(AggregationFunc.MAX, PieDataProcessor.toFunc(new MaxAggregation()));
        // approx unique count 对齐 Palantir 第六种聚合
        Assert.assertEquals(AggregationFunc.APPROX_CARDINALITY,
                PieDataProcessor.toFunc(new ApproxUniqueCountAggregation()));
    }

    // ------------------------------------------------------------------
    // buildCriteria：白名单顺序与别名
    // ------------------------------------------------------------------

    @Test
    public void countCriteriaHasNoMetricProperty() {
        AggregationCriteria criteria = PieDataProcessor.buildCriteria(
                PROP_GROUP, AggregationFunc.COUNT, null);
        Assert.assertTrue("分组属性必须进 targetCols", criteria.getTargetCols().contains(PROP_GROUP));
        Assert.assertEquals(1, criteria.getGroupKeys().size());
        Assert.assertEquals(PROP_GROUP, criteria.getGroupKeys().get(0).column());
        Assert.assertEquals(AggregationFunc.COUNT, criteria.getMetrics().get(0).func());
        Assert.assertNull("COUNT 不接受度量列", criteria.getMetrics().get(0).property());
    }

    @Test
    public void nonCountCriteriaCarriesMetricProperty() {
        AggregationCriteria criteria = PieDataProcessor.buildCriteria(
                PROP_GROUP, AggregationFunc.SUM, PROP_VALUE);
        Assert.assertTrue("度量属性必须进 targetCols", criteria.getTargetCols().contains(PROP_VALUE));
        Assert.assertEquals(AggregationFunc.SUM, criteria.getMetrics().get(0).func());
        Assert.assertEquals(PROP_VALUE, criteria.getMetrics().get(0).property());
    }

    // ------------------------------------------------------------------
    // normalizeMetric：类型归一
    // ------------------------------------------------------------------

    @Test
    public void metricValueNormalized() {
        Assert.assertEquals(5L, PieDataProcessor.normalizeMetric(5));
        Assert.assertEquals(5L, PieDataProcessor.normalizeMetric(5L));
        Assert.assertEquals(2.5d, PieDataProcessor.normalizeMetric(2.5d));
        Assert.assertNull("null 保留（该分组无值是真实数据）", PieDataProcessor.normalizeMetric(null));
        Assert.assertEquals(3.14d, PieDataProcessor.normalizeMetric("3.14"));
    }

    // ------------------------------------------------------------------
    // assemble：null 组跳过、降序、truncated 透传
    // ------------------------------------------------------------------

    @Test
    public void assembleSkipsNullGroupsAndSortsDescending() {
        RowMap r1 = new RowMap();
        r1.put("c0", "华东");
        r1.put("m0", 30);
        RowMap rNull = new RowMap();
        rNull.put("c0", null);
        rNull.put("m0", 99);
        RowMap r2 = new RowMap();
        r2.put("c0", "华北");
        r2.put("m0", 50);

        JSONObject biz = PieDataProcessor.assemble(List.of(r1, rNull, r2), true);
        JSONArray rows = biz.getJSONArray("rows");
        Assert.assertEquals("null 分组跳过（缺口语义）", 2, rows.size());
        Assert.assertEquals("按 m0 降序", "华北", rows.getJSONObject(0).getString("c0"));
        Assert.assertEquals("华东", rows.getJSONObject(1).getString("c0"));
        Assert.assertTrue(biz.getBooleanValue("truncated"));
    }

    @Test
    public void assembleKeepsNullMetricAtEnd() {
        RowMap r1 = new RowMap();
        r1.put("c0", "华东");
        r1.put("m0", null);
        RowMap r2 = new RowMap();
        r2.put("c0", "华北");
        r2.put("m0", 10);

        JSONObject biz = PieDataProcessor.assemble(List.of(r1, r2), false);
        JSONArray rows = biz.getJSONArray("rows");
        Assert.assertEquals("有值在前、null 排最后", "华北", rows.getJSONObject(0).getString("c0"));
        Assert.assertNull(rows.getJSONObject(1).get("m0"));
        Assert.assertFalse(biz.getBooleanValue("truncated"));
    }
}
