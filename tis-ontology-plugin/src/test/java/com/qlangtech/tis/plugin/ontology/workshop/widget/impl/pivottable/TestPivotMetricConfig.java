package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.pivottable;

import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@link PivotMetricConfig} 元素类的映射与 identity 契约。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class TestPivotMetricConfig {

    @Test
    public void aggregationTypeMapsToPushdownFunc() {
        Assert.assertEquals(AggregationFunc.SUM, map(PivotMetricConfig.AggregationType.sum));
        Assert.assertEquals("count 恒映射 COUNT(*)（不数某列非空值）",
                AggregationFunc.COUNT, map(PivotMetricConfig.AggregationType.count));
        Assert.assertEquals(AggregationFunc.AVG, map(PivotMetricConfig.AggregationType.avg));
        Assert.assertEquals(AggregationFunc.MIN, map(PivotMetricConfig.AggregationType.min));
        Assert.assertEquals(AggregationFunc.MAX, map(PivotMetricConfig.AggregationType.max));
        // cardinality 对齐 Palantir 第六种 metric；MySQL 方言回退精确 COUNT(DISTINCT)
        Assert.assertEquals(AggregationFunc.APPROX_CARDINALITY, map(PivotMetricConfig.AggregationType.cardinality));
    }

    @Test
    public void identityValueIsName() {
        PivotMetricConfig m = new PivotMetricConfig();
        m.name = "amount_sum";
        m.title = "销售额求和";
        Assert.assertEquals("type-13 行定位键是 name（英文标识），不是 title",
                "amount_sum", m.identityValue());
    }

    private static AggregationFunc map(PivotMetricConfig.AggregationType type) {
        PivotMetricConfig m = new PivotMetricConfig();
        m.aggregation = type;
        return m.toAggregationFunc();
    }
}
