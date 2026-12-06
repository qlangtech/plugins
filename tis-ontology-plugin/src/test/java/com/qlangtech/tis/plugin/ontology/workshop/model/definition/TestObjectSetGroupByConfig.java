package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * {@link ObjectSetGroupByConfig} 的纯函数面：枚举映射、{@link AggregationCriteria} 构造、
 * 指标行校验（行级，跨字段与上游相关的部分在 validateAll 里走本体上下文，不在本类覆盖）。
 *
 * <p>纯单测：直接 new + 赋字段，不碰本体上下文。别名重映射 / 排序 / 切页在
 * {@code TestObjectSetGroupByQuery}（同 module，variable 包，为了包级可见的静态方法）。
 */
public class TestObjectSetGroupByConfig {

  private static GroupMetricConfig metric(String alias, ObjectSetAggregationConfig.AggregationType type, String aggCol) {
    GroupMetricConfig row = new GroupMetricConfig();
    row.alias = alias;
    row.aggregationType = type;
    row.aggCol = aggCol;
    return row;
  }

  private static ObjectSetGroupByConfig configOf(String groupCol, GroupMetricConfig... metrics) {
    ObjectSetGroupByConfig config = new ObjectSetGroupByConfig();
    config.groupCol = groupCol;
    config.metrics = metrics.length == 0 ? null : Arrays.asList(metrics);
    return config;
  }

  // ==================================================================
  // toAggregationFunc：六常量穷尽映射
  // ==================================================================

  @Test
  public void aggregationFuncMappingCoversAllConstants() {
    Assert.assertEquals(AggregationFunc.COUNT,
            metric("cnt", ObjectSetAggregationConfig.AggregationType.count, null).toAggregationFunc());
    Assert.assertEquals(AggregationFunc.SUM,
            metric("amt", ObjectSetAggregationConfig.AggregationType.sum, "amount").toAggregationFunc());
    // ⚠️ 线格式 token 是 average 不是 avg
    Assert.assertEquals(AggregationFunc.AVG,
            metric("avg", ObjectSetAggregationConfig.AggregationType.average, "amount").toAggregationFunc());
    Assert.assertEquals(AggregationFunc.MIN,
            metric("mn", ObjectSetAggregationConfig.AggregationType.min, "price").toAggregationFunc());
    Assert.assertEquals(AggregationFunc.MAX,
            metric("mx", ObjectSetAggregationConfig.AggregationType.max, "price").toAggregationFunc());
    Assert.assertEquals(AggregationFunc.APPROX_CARDINALITY,
            metric("au", ObjectSetAggregationConfig.AggregationType.approx_unique, "uid").toAggregationFunc());
  }

  // ==================================================================
  // buildAggregationCriteria
  // ==================================================================

  @Test
  public void buildCriteriaWithGroupAndMetrics() {
    ObjectSetGroupByConfig config = configOf("city",
            metric("cnt", ObjectSetAggregationConfig.AggregationType.count, "whatever"),
            metric("amt_sum", ObjectSetAggregationConfig.AggregationType.sum, "amount"));

    AggregationCriteria agg = config.buildAggregationCriteria();

    Assert.assertEquals(1, agg.getGroupKeys().size());
    Assert.assertEquals("city", agg.getGroupKeys().get(0).column());
    // count 行配了 aggCol 也被忽略（不进 targetCols、property=null）
    Assert.assertEquals(Arrays.asList(
                    new AggregationCriteria.Metric(AggregationFunc.COUNT, null),
                    new AggregationCriteria.Metric(AggregationFunc.SUM, "amount")),
            agg.getMetrics());
    Assert.assertTrue(agg.getTargetCols().contains("city"));
    Assert.assertTrue(agg.getTargetCols().contains("amount"));
    Assert.assertFalse("count 行的 aggCol 不应进入 targetCols", agg.getTargetCols().contains("whatever"));
  }

  /** groupCol 留空 = 无 GROUP BY 全表标量聚合：无分组键、有指标 */
  @Test
  public void buildCriteriaWithoutGroupColIsScalarAggregation() {
    AggregationCriteria agg = configOf(null,
            metric("total", ObjectSetAggregationConfig.AggregationType.sum, "amount")).buildAggregationCriteria();

    Assert.assertTrue(agg.getGroupKeys().isEmpty());
    Assert.assertEquals(1, agg.getMetrics().size());
  }

  /** metrics 为 null（XStream 不走字段初值）+ 有分组列 = 按分组键去重，合法 */
  @Test
  public void buildCriteriaWithNullMetricsIsDedupShape() {
    AggregationCriteria agg = configOf("city").buildAggregationCriteria();
    Assert.assertTrue(agg.getMetrics().isEmpty());
    Assert.assertEquals(1, agg.getGroupKeys().size());
  }

  /** groupCol 与 metrics 双空 = select from t，构造期即拒绝 */
  @Test
  public void buildCriteriaRejectsBothEmpty() {
    try {
      configOf(null).buildAggregationCriteria();
      Assert.fail("IllegalStateException expected");
    } catch (IllegalStateException expect) {
      // expected
    }
  }

  /** 非 count 行 aggCol 空白：构造期兜底拒绝（保存期 validateMetricRows 先拦） */
  @Test
  public void buildCriteriaRejectsNonCountBlankAggCol() {
    try {
      configOf("city", metric("amt", ObjectSetAggregationConfig.AggregationType.sum, " ")).buildAggregationCriteria();
      Assert.fail("IllegalStateException expected");
    } catch (IllegalStateException expect) {
      // expected
    }
  }

  /** 坏行（枚举缺失）作废而不是让整次取数 500 */
  @Test
  public void buildCriteriaSkipsInvalidRows() {
    GroupMetricConfig bad = new GroupMetricConfig();
    bad.alias = "bad"; // aggregationType 缺（XStream 不走构造器，坏行可能枚举为 null）
    AggregationCriteria agg = configOf("city", bad,
            metric("cnt", ObjectSetAggregationConfig.AggregationType.count, null)).buildAggregationCriteria();
    Assert.assertEquals(Collections.singletonList(new AggregationCriteria.Metric(AggregationFunc.COUNT, null)),
            agg.getMetrics());
  }

  // ==================================================================
  // validateMetricRows
  // ==================================================================

  @Test
  public void validateAcceptsWellFormedRows() {
    Assert.assertTrue(ObjectSetGroupByConfig.validateMetricRows(Arrays.asList(
            metric("cnt", ObjectSetAggregationConfig.AggregationType.count, null),
            metric("amt", ObjectSetAggregationConfig.AggregationType.sum, "amount"))).isEmpty());
    // 空列表 / null 列表都合法
    Assert.assertTrue(ObjectSetGroupByConfig.validateMetricRows(null).isEmpty());
    Assert.assertTrue(ObjectSetGroupByConfig.validateMetricRows(Collections.emptyList()).isEmpty());
  }

  @Test
  public void validateRejectsBlankAlias() {
    List<String> errors = ObjectSetGroupByConfig.validateMetricRows(
            Collections.singletonList(metric("  ", ObjectSetAggregationConfig.AggregationType.count, null)));
    Assert.assertEquals(1, errors.size());
    Assert.assertTrue(errors.get(0).contains("alias"));
  }

  @Test
  public void validateRejectsDuplicateAlias() {
    List<String> errors = ObjectSetGroupByConfig.validateMetricRows(Arrays.asList(
            metric("amt", ObjectSetAggregationConfig.AggregationType.sum, "amount"),
            metric("amt", ObjectSetAggregationConfig.AggregationType.average, "price")));
    Assert.assertEquals(1, errors.size());
    Assert.assertTrue(errors.get(0).contains("duplicate metric alias"));
  }

  @Test
  public void validateRejectsNonCountBlankAggColButAllowsCount() {
    List<String> errors = ObjectSetGroupByConfig.validateMetricRows(Arrays.asList(
            metric("cnt", ObjectSetAggregationConfig.AggregationType.count, null),
            metric("amt", ObjectSetAggregationConfig.AggregationType.sum, null)));
    Assert.assertEquals(1, errors.size());
    Assert.assertTrue(errors.get(0).contains("requires a non-blank aggCol"));
  }

  /** 同 (func,col) 双别名会共占一个 m 槽位（criteria 去重），配置期必须拒绝 */
  @Test
  public void validateRejectsDuplicateFuncColPair() {
    List<String> errors = ObjectSetGroupByConfig.validateMetricRows(Arrays.asList(
            metric("a1", ObjectSetAggregationConfig.AggregationType.sum, "amount"),
            metric("a2", ObjectSetAggregationConfig.AggregationType.sum, " amount ")));
    Assert.assertEquals(1, errors.size());
    Assert.assertTrue(errors.get(0).contains("duplicate metric"));
  }
}
