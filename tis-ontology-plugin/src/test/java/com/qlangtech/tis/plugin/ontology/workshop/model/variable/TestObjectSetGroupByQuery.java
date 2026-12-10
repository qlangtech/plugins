package com.qlangtech.tis.plugin.ontology.workshop.model.variable;

import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeBinding;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.GroupMetricConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetAggregationConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetGroupByConfig;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * 分组行集取数分支的三个纯函数：别名重映射（{@code c0/m{i}} → {@code groupCol/alias}）、
 * JVM 侧排序、页切片。静态方法在 {@link ObjectSetVariable} 里是包级可见，本测试同包直调。
 *
 * <p>纯单测：criteria 与聚合行都是手工构造，不碰本体上下文与数据库。
 */
public class TestObjectSetGroupByQuery {

  private static GroupMetricConfig metric(String alias, ObjectSetAggregationConfig.AggregationType type, String aggCol) {
    GroupMetricConfig row = new GroupMetricConfig();
    row.alias = alias;
    row.aggregationType = type;
    row.aggCol = aggCol;
    return row;
  }

  private static ObjectSetGroupByConfig configOf(String groupCol, GroupMetricConfig... metrics) {
    ObjectSetGroupByConfig config = new ObjectSetGroupByConfig();
    config.objectSetVariableId = "orders";
    config.groupCol = groupCol;
    config.metrics = Arrays.asList(metrics);
    return config;
  }

  private static RowMap aggRow(Object groupVal, Object... metricVals) {
    RowMap row = new RowMap();
    row.put(AggregationCriteria.GROUP_ALIAS, groupVal);
    for (int i = 0; i < metricVals.length; i++) {
      row.put(AggregationCriteria.metricAlias(i), metricVals[i]);
    }
    return row;
  }

  // ==================================================================
  // remapGroupByRows
  // ==================================================================

  @Test
  public void remapKeysFollowSyntheticSchema() {
    ObjectSetGroupByConfig config = configOf("city",
            metric("cnt", ObjectSetAggregationConfig.AggregationType.count, null),
            metric("amt", ObjectSetAggregationConfig.AggregationType.sum, "amount"));
    AggregationCriteria agg = config.buildAggregationCriteria();

    List<RowMap> rows = ObjectSetVariable.remapGroupByRows(Arrays.asList(
            aggRow("杭州", 3L, 120), aggRow("上海", 5L, 88)), config, agg);

    Assert.assertEquals(2, rows.size());
    Assert.assertEquals("杭州", rows.get(0).get("city"));
    Assert.assertEquals(3L, rows.get(0).get("cnt"));
    Assert.assertEquals(120, rows.get(0).get("amt"));
    Assert.assertEquals("上海", rows.get(1).get("city"));
    // 槽位按 metricIndex 反查：count 是 m0、sum 是 m1，别名不依赖配置行顺位与物理列名
    Assert.assertEquals(88, rows.get(1).get("amt"));
  }

  /** groupCol 留空（全表标量聚合）：行里没有分组键，只有别名 */
  @Test
  public void remapWithoutGroupColOmitsGroupKey() {
    ObjectSetGroupByConfig config = configOf(null,
            metric("total", ObjectSetAggregationConfig.AggregationType.sum, "amount"));
    AggregationCriteria agg = config.buildAggregationCriteria();

    List<RowMap> rows = ObjectSetVariable.remapGroupByRows(
            Collections.singletonList(aggRow(null, 42)), config, agg);

    Assert.assertEquals(1, rows.size());
    Assert.assertFalse(rows.get(0).containsKey("groupCol"));
    Assert.assertEquals(42, rows.get(0).get("total"));
  }

  /** 绕过表单的坏配置里 (func,col) 重复：两别名读到同一槽位（等值），不崩 */
  @Test
  public void remapWithDuplicateFuncColReadsSameSlot() {
    ObjectSetGroupByConfig config = configOf("city",
            metric("a1", ObjectSetAggregationConfig.AggregationType.sum, "amount"),
            metric("a2", ObjectSetAggregationConfig.AggregationType.sum, "amount"));
    AggregationCriteria agg = config.buildAggregationCriteria();

    List<RowMap> rows = ObjectSetVariable.remapGroupByRows(
            Collections.singletonList(aggRow("杭州", 7)), config, agg);

    Assert.assertEquals(7, rows.get(0).get("a1"));
    Assert.assertEquals(7, rows.get(0).get("a2"));
  }

  // ==================================================================
  // sortGroupByRows
  // ==================================================================

  private static ObjectTypeBinding.DataSourceQueryCriteria criteriaWithOrder(String col, boolean asc) {
    ObjectTypeBinding.DataSourceQueryCriteria criteria = new ObjectTypeBinding.DataSourceQueryCriteria();
    if (col != null) {
      criteria.addTargetCol(col);
      criteria.setOrderBy(col, asc);
    }
    return criteria;
  }

  /** 重映射后的行（键 = 合成 schema 列名），排序 / 切页作用在这种行上 */
  private static RowMap schemaRow(Object cityVal) {
    RowMap row = new RowMap();
    row.put("city", cityVal);
    return row;
  }

  @Test
  public void sortAscAndDesc() {
    ObjectSetGroupByConfig config = configOf("city",
            metric("cnt", ObjectSetAggregationConfig.AggregationType.count, null));
    List<RowMap> rows = Arrays.asList(schemaRow("杭州"), schemaRow("上海"));

    ObjectSetVariable.sortGroupByRows(rows, config, criteriaWithOrder("city", true));
    Assert.assertEquals("上海", rows.get(0).get("city"));

    ObjectSetVariable.sortGroupByRows(rows, config, criteriaWithOrder("city", false));
    Assert.assertEquals("杭州", rows.get(0).get("city"));
  }

  /** null 值恒排末尾（与方向无关） */
  @Test
  public void sortNullsAlwaysLast() {
    ObjectSetGroupByConfig config = configOf("city",
            metric("cnt", ObjectSetAggregationConfig.AggregationType.count, null));
    List<RowMap> rows = Arrays.asList(schemaRow(null), schemaRow("上海"));

    ObjectSetVariable.sortGroupByRows(rows, config, criteriaWithOrder("city", true));
    Assert.assertTrue(rows.get(1).containsKey("city") && rows.get(1).get("city") == null);

    ObjectSetVariable.sortGroupByRows(rows, config, criteriaWithOrder("city", false));
    Assert.assertTrue(rows.get(1).containsKey("city") && rows.get(1).get("city") == null);
  }

  /** 无排序要求时保持原序 */
  @Test
  public void sortSkipsWhenNoOrderBy() {
    ObjectSetGroupByConfig config = configOf("city");
    List<RowMap> rows = Arrays.asList(schemaRow("b"), schemaRow("a"));
    ObjectSetVariable.sortGroupByRows(rows, config, new ObjectTypeBinding.DataSourceQueryCriteria());
    Assert.assertEquals("b", rows.get(0).get("city"));
  }

  /** 排序列不在本定义 schema 里：抛（防注入边界与 setOrderBy 同口径） */
  @Test
  public void sortRejectsUnknownColumn() {
    ObjectSetGroupByConfig config = configOf("city");
    try {
      ObjectSetVariable.sortGroupByRows(new java.util.ArrayList<>(), config, criteriaWithOrder("evil_col", true));
      Assert.fail("IllegalArgumentException expected");
    } catch (IllegalArgumentException expect) {
      // expected
    }
  }

  // ==================================================================
  // slicePage
  // ==================================================================

  private List<RowMap> rowsOf(int n) {
    java.util.List<RowMap> rows = new java.util.ArrayList<>();
    for (int i = 0; i < n; i++) {
      rows.add(schemaRow("g" + i));
    }
    return rows;
  }

  private static ObjectTypeBinding.DataSourceQueryCriteria paged(Integer page, Integer pageSize) {
    ObjectTypeBinding.DataSourceQueryCriteria criteria = new ObjectTypeBinding.DataSourceQueryCriteria();
    criteria.setPage(page);
    criteria.setPageSize(pageSize);
    return criteria;
  }

  @Test
  public void slicePages() {
    List<RowMap> rows = rowsOf(25);
    List<RowMap> page1 = ObjectSetVariable.slicePage(rows, paged(1, 10));
    List<RowMap> page2 = ObjectSetVariable.slicePage(rows, paged(2, 10));
    List<RowMap> page3 = ObjectSetVariable.slicePage(rows, paged(3, 10));
    List<RowMap> page4 = ObjectSetVariable.slicePage(rows, paged(4, 10));

    Assert.assertEquals(10, page1.size());
    Assert.assertEquals("g0", page1.get(0).get("city"));
    Assert.assertEquals(10, page2.size());
    Assert.assertEquals("g10", page2.get(0).get("city"));
    Assert.assertEquals(5, page3.size());
    Assert.assertTrue(page4.isEmpty());
  }

  /** page / pageSize 缺失或非法：不切片整表返回 */
  @Test
  public void sliceSkipsWithoutValidPaging() {
    List<RowMap> rows = rowsOf(3);
    Assert.assertSame(rows, ObjectSetVariable.slicePage(rows, new ObjectTypeBinding.DataSourceQueryCriteria()));
    Assert.assertEquals(3, ObjectSetVariable.slicePage(rows, paged(0, 10)).size());
    Assert.assertEquals(3, ObjectSetVariable.slicePage(rows, paged(1, 0)).size());
  }
}
