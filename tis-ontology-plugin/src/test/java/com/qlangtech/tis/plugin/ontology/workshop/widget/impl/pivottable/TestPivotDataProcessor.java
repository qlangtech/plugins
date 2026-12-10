package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.pivottable;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.aggregation.GroupKey;
import com.qlangtech.tis.plugin.ontology.aggregation.TimeGranularity;
import com.qlangtech.tis.plugin.ontology.workshop.model.TemporalBucketing;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

/**
 * {@link PivotDataProcessor} 的纯函数部分：条件组装、别名槽位对齐、时间标签还原、响应装配。
 *
 * <p>纯函数：不碰数据源、不碰变量、不碰请求上下文。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class TestPivotDataProcessor {

    private static final String PROP_ROW = "region";
    private static final String PROP_COLUMN = "year";
    private static final String PROP_TIME = "created_at";
    private static final String PROP_VALUE = "amount";

    // ------------------------------------------------------------------
    // buildCriteria：白名单顺序与别名对齐
    // ------------------------------------------------------------------

    @Test
    public void criteriaAddsAllTargetColsBeforeGroupAndMetrics() {
        List<PivotMetricConfig> metrics = List.of(
                metric("m_sum", PROP_VALUE, PivotMetricConfig.AggregationType.sum),
                metric("m_count", null, PivotMetricConfig.AggregationType.count));
        AggregationCriteria criteria = PivotDataProcessor.buildCriteria(
                GroupKey.rawColumn(PROP_ROW), GroupKey.rawColumn(PROP_COLUMN), metrics);

        // 行 + 列 + 非 COUNT 度量属性都要进 targetCols（addGroupKey/addMetric 的白名单判据）
        Assert.assertTrue(criteria.getTargetCols().containsAll(List.of(PROP_ROW, PROP_COLUMN, PROP_VALUE)));
        Assert.assertEquals(2, criteria.getGroupKeys().size());
        // 指标按配置顺序追加；COUNT 强制 property=null（COUNT(*)）
        Assert.assertEquals(AggregationFunc.SUM, criteria.getMetrics().get(0).func());
        Assert.assertEquals(PROP_VALUE, criteria.getMetrics().get(0).property());
        Assert.assertEquals(AggregationFunc.COUNT, criteria.getMetrics().get(1).func());
        Assert.assertNull("COUNT 不接受度量列", criteria.getMetrics().get(1).property());
    }

    @Test
    public void singleKeyAndScalarCriteriaKeepAliasAlignment() {
        List<PivotMetricConfig> metrics = List.of(
                metric("m_sum", PROP_VALUE, PivotMetricConfig.AggregationType.sum),
                metric("m_count", null, PivotMetricConfig.AggregationType.count));

        // 主查询：row + column → SUM 占 m0、COUNT 占 m1
        AggregationCriteria main = PivotDataProcessor.buildCriteria(
                GroupKey.rawColumn(PROP_ROW), GroupKey.rawColumn(PROP_COLUMN), metrics);
        // 合计行：column 单键；合计角格：空分组键 —— 指标追加顺序相同，槽位必须与主查询一致
        AggregationCriteria totalsByColumn = PivotDataProcessor.buildCriteria(
                GroupKey.rawColumn(PROP_COLUMN), null, metrics);
        AggregationCriteria grand = PivotDataProcessor.buildCriteria(null, null, metrics);

        Assert.assertEquals(main.metricIndex(AggregationFunc.SUM, PROP_VALUE),
                totalsByColumn.metricIndex(AggregationFunc.SUM, PROP_VALUE));
        Assert.assertEquals(main.metricIndex(AggregationFunc.COUNT, null),
                grand.metricIndex(AggregationFunc.COUNT, null));
        // 合计查询不带另一个维度
        Assert.assertEquals(1, totalsByColumn.getGroupKeys().size());
        Assert.assertEquals(PROP_COLUMN, totalsByColumn.getGroupKeys().get(0).column());
        Assert.assertEquals(0, grand.getGroupKeys().size());
    }

    // ------------------------------------------------------------------
    // metricMetas：去重导致配置下标 ≠ 别名下标，前端列头必须以 meta 为准
    // ------------------------------------------------------------------

    @Test
    public void duplicatedMetricOccupiesOneSlotAndFirstWins() {
        List<PivotMetricConfig> metrics = List.of(
                metric("amount_sum", PROP_VALUE, PivotMetricConfig.AggregationType.sum),
                metric("amount_sum_alias", PROP_VALUE, PivotMetricConfig.AggregationType.sum),
                metric("order_count", null, PivotMetricConfig.AggregationType.count));
        AggregationCriteria criteria = PivotDataProcessor.buildCriteria(
                GroupKey.rawColumn(PROP_ROW), GroupKey.rawColumn(PROP_COLUMN), metrics);

        List<JSONObject> metas = PivotDataProcessor.metricMetas(criteria, metrics);
        // 相同 (sum, amount) 去重共用槽位 → 3 行配置只出 2 个 meta
        Assert.assertEquals(2, metas.size());
        Assert.assertEquals("m0", metas.get(0).getString("alias"));
        Assert.assertEquals("amount_sum", metas.get(0).getString("name"));
        Assert.assertEquals("sum", metas.get(0).getString("func"));
        Assert.assertEquals(PROP_VALUE, metas.get(0).getString("property"));
        Assert.assertEquals("m1", metas.get(1).getString("alias"));
        Assert.assertEquals("order_count", metas.get(1).getString("name"));
        Assert.assertNull("COUNT 度量的 property 下发为 null", metas.get(1).getString("property"));
    }

    @Test
    public void metricTitleFallsBackToName() {
        PivotMetricConfig withTitle = metric("k", PROP_VALUE, PivotMetricConfig.AggregationType.sum);
        withTitle.title = "销售额求和";
        Assert.assertEquals("销售额求和", withTitle.displayTitle());
        Assert.assertEquals("title 留空回落 name", "k",
                metric("k", PROP_VALUE, PivotMetricConfig.AggregationType.sum).displayTitle());
    }

    // ------------------------------------------------------------------
    // 时间分桶：分组值是 SQL 返回的对齐序号，必须转人类可读标签
    // ------------------------------------------------------------------

    @Test
    public void temporalGroupValueBecomesLabelAndOthersPassThrough() {
        GroupKey monthKey = PivotDataProcessor.dimensionKey(PROP_TIME, TimeGranularity.MONTH, 1);
        Assert.assertTrue(monthKey.isTemporal());
        // 月序号是「绝对年*12 + 月序」：24321 = 2026*12 + 9 → 2026-10（年/季/月不走 epoch 偏移）
        Assert.assertEquals("2026-10", PivotDataProcessor.dimValue(monthKey, 24321));
        // 非时间键原样透传（含 null 键：合计查询只带单键时另一列不存在）
        Assert.assertEquals("EU", PivotDataProcessor.dimValue(null, "EU"));
        Assert.assertEquals("EU", PivotDataProcessor.dimValue(GroupKey.rawColumn(PROP_ROW), "EU"));
    }

    @Test
    public void granularityUnitsNormalizeToAtLeastOne() {
        GroupKey key = PivotDataProcessor.dimensionKey(PROP_TIME, TimeGranularity.WEEK, null);
        Assert.assertEquals("units 为空归一为 1", 1, key.unitValue());
        Assert.assertEquals("units 非法值归一为 1", 2,
                PivotDataProcessor.dimensionKey(PROP_TIME, TimeGranularity.WEEK, 2).unitValue());
    }

    @Test
    public void temporalBucketLabelGoldenCases() {
        // 与 TemporalBucketing#bucketStart 共用公式；标签形态是「前端按标签反解桶区间」的契约。
        // 注意年/季/月的序号是「绝对年（年*4/年*12 + 子序）」，不走 epoch 偏移；日/周走 epoch。
        Assert.assertEquals("2026", TemporalBucketing.label(TimeGranularity.YEAR, 1, 2026));
        // 8107 = 2026*4 + 3 → 2026 年第 4 季
        Assert.assertEquals("2026-Q4", TemporalBucketing.label(TimeGranularity.QUARTER, 1, 8107));
        // 24321 = 2026*12 + 9 → 2026 年 10 月
        Assert.assertEquals("2026-10", TemporalBucketing.label(TimeGranularity.MONTH, 1, 24321));
        // 20741 = epoch 起第 20454 天（2026-01-01）+ 287 天
        Assert.assertEquals("2026-10-15", TemporalBucketing.label(TimeGranularity.DAY, 1, 20741));
        // 双周桶：奇数序号先按 unit=2 向下对齐（2963 → 2962）再还原成桶起点（周一）
        Assert.assertEquals("2026-10-12", TemporalBucketing.label(TimeGranularity.WEEK, 2, 2963));
    }

    // ------------------------------------------------------------------
    // convertRows / scalarRow / assemble
    // ------------------------------------------------------------------

    @Test
    public void convertRowsLabelsGroupKeysAndPassesMetrics() {
        RowMap row = new RowMap();
        row.put("c0", "EU");
        row.put("c1", 24321); // 月序号（绝对年*12 + 月序）= 2026-10
        row.put("m0", 3200);

        JSONArray rows = PivotDataProcessor.convertRows(List.of(row),
                GroupKey.rawColumn(PROP_ROW),
                PivotDataProcessor.dimensionKey(PROP_TIME, TimeGranularity.MONTH, 1));

        Assert.assertEquals(1, rows.size());
        JSONObject o = rows.getJSONObject(0);
        Assert.assertEquals("EU", o.getString("c0"));
        Assert.assertEquals("时间序号已转标签", "2026-10", o.getString("c1"));
        Assert.assertEquals(3200, o.getIntValue("m0"));
    }

    @Test
    public void scalarRowKeepsOnlyMetricKeys() {
        RowMap row = new RowMap();
        row.put("m0", 999);
        JSONObject grand = PivotDataProcessor.scalarRow(List.of(row));
        Assert.assertEquals(999, grand.getIntValue("m0"));
        Assert.assertEquals("空结果返回空对象，不抛", 0, PivotDataProcessor.scalarRow(List.of()).size());
    }

    @Test
    public void assembleOmitsTotalsKeyWhenSwitchOff() {
        List<JSONObject> metas = List.of(new JSONObject());
        JSONObject withTotals = PivotDataProcessor.assemble(new JSONArray(), false, metas,
                new JSONObject(), new JSONObject(), new JSONObject());
        Assert.assertTrue(withTotals.containsKey("totals"));
        Assert.assertTrue(withTotals.getBooleanValue("truncated") == false);

        JSONObject withoutTotals = PivotDataProcessor.assemble(new JSONArray(), true, metas,
                new JSONObject(), new JSONObject(), null);
        Assert.assertFalse("合计开关全关时 totals 键不下发", withoutTotals.containsKey("totals"));
        Assert.assertTrue(withoutTotals.getBooleanValue("truncated"));
    }

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    private static PivotMetricConfig metric(String name, String property, PivotMetricConfig.AggregationType agg) {
        PivotMetricConfig m = new PivotMetricConfig();
        m.name = name;
        m.property = property;
        m.aggregation = agg;
        return m;
    }
}
