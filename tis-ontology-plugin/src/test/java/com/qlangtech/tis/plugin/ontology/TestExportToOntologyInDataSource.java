package com.qlangtech.tis.plugin.ontology;

import com.google.common.collect.Lists;
import com.qlangtech.tis.plugin.ds.ColumnMetaData;
import com.qlangtech.tis.plugin.ds.DataType;
import com.qlangtech.tis.plugin.ds.JDBCTypes;
import com.qlangtech.tis.plugin.ontology.impl.objtype.DataSourceBinding;
import com.qlangtech.tis.plugin.ontology.impl.objtype.DefaultOntologyObjectType;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypePropertiesRelevant;
import com.qlangtech.tis.plugin.ontology.impl.objtype.impl.primarykeysetter.PrimaryKey4OneField;
import com.qlangtech.tis.sql.parser.tuple.creator.EntityName;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Optional;

/**
 * 钉 {@link ExportToOntologyInDataSource#buildObjectType}（即 manipuldateProcess 循环体内
 * 每张表的组装逻辑）的硬约束：<b>导出落盘的 binding 必须带齐 dbName 与 physicalTableName</b>。
 *
 * <p>背景 case：导出 test2 域 payinfo 时落盘 XML 的 binding 只有 dbName，缺 physicalTableName ——
 * 取数路径（executeQuery/countQuery/executeAggregation）直接取该属性无回落，查询时会拼出
 * {@code from null}。manipuldateProcess 依赖活数据源连接无法整体单测，组装逻辑已抽成
 * 包级纯函数；本类钉它的产物契约，「缺字段必被拦」的闸门本身由
 * TestObjectTypeBeforeSavedCascade 负责，两条互为表里。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class TestExportToOntologyInDataSource {

    private static final String DB_NAME = "order2";
    private static final String TAB = "payinfo";

    /**
     * 正常导出形态：dbName 即导出源数据源 identityValue，physicalTableName 即源表名，
     * 两者都物化非空；主键从列元数据中选出。
     */
    @Test
    public void bindingFieldsAreMaterializedNonEmpty() {
        DefaultOntologyObjectType objectType = build();
        DataSourceBinding binding = (DataSourceBinding) objectType.getDataSourceBinding();

        Assert.assertFalse("dbName 必须物化", org.apache.commons.lang3.StringUtils.isEmpty(binding.dbName));
        Assert.assertEquals(DB_NAME, binding.dbName);
        Assert.assertFalse("physicalTableName 必须物化（缺了查询拼出 from null）",
                org.apache.commons.lang3.StringUtils.isEmpty(binding.physicalTableName));
        Assert.assertEquals(TAB, binding.physicalTableName);
        // ObjectType 逻辑名与物理表名同源
        Assert.assertEquals(TAB, objectType.getName());

        // 主键从列元数据选出
        ObjectTypePropertiesRelevant relevant = (ObjectTypePropertiesRelevant) objectType.getMultiStepsSavedItems()[2];
        Assert.assertEquals("pay_id", ((PrimaryKey4OneField) relevant.pkSetter).pkField);
        // titleKey 必须物化：最终被主键列覆盖
        Assert.assertFalse("titleKey 必须物化", org.apache.commons.lang3.StringUtils.isEmpty(relevant.titleKey));
        Assert.assertEquals("titleKey 应被主键列覆盖", "pay_id", relevant.titleKey);

        // alias/description 是 Validator.require 字段，导出物化时与 name（即物理表名）同源
        com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeProfile profile =
                (com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeProfile) objectType.getMultiStepsSavedItems()[0];
        Assert.assertFalse("alias 必须物化", org.apache.commons.lang3.StringUtils.isEmpty(profile.alias));
        Assert.assertFalse("description 必须物化", org.apache.commons.lang3.StringUtils.isEmpty(profile.description));
        Assert.assertEquals("alias 应与 name 同源", profile.name, profile.alias);
        Assert.assertEquals("description 应与 name 同源", profile.name, profile.description);
    }

    /**
     * 空列列表守卫：tableMetadata 为空时主键循环不会命中任何列，titleKey 不得是 null ——
     * 仍是第一轮兜底循环之外的合法空态还是直接拒绝，取决于组装实现；这里钉住的是
     * 「不产出 titleKey 为 null 的对象」，与 selectKey 依赖 titleKey 展示列的取数路径呼应。
     */
    @Test
    public void emptyColumnListMustNotProduceNullTitleKey() {
        try {
            ExportToOntologyInDataSource.buildObjectType(DB_NAME, EntityName.parse(TAB), Lists.newArrayList());
            Assert.fail("空列列表必须在组装期即被拒绝");
        } catch (RuntimeException e) {
            // 期待抛 IllegalArgumentException/IllegalStateException 之类的拒绝；若是 NPE 则看 message
            Assert.assertTrue("拒绝信息应指明列元数据为空",
                    String.valueOf(e.getMessage()).contains("tableMetadata") || String.valueOf(e.getMessage()).contains("column"));
        }
    }

    /**
     * 组装产物必须<b>天生</b>满足 {@link DataSourceBinding#beforeSaved} 的非空断言：
     * 经 Ontology#beforeSaved 的 steps 级联全程不抛 —— 即导出路径永远不会把缺字段的
     * binding 写进插件仓库。
     */
    @Test
    public void assembledBindingAlwaysPassesBeforeSavedGuard() {
        DefaultOntologyObjectType objectType = build();
        // 不抛即通过；若这里抛了说明组装契约被破坏
        objectType.beforeSaved(null, Optional.empty());
    }

    /**
     * 即便 EntityName 带库名限定（理论上 targetTables 来自 TableInDB 是裸表名），
     * physicalTableName 也只取表名部分，不带库名前缀。
     */
    @Test
    public void qualifiedEntityNameYieldsBarePhysicalTableName() {
        DefaultOntologyObjectType objectType = ExportToOntologyInDataSource.buildObjectType(
                DB_NAME, EntityName.parse(DB_NAME + "." + TAB), cols());
        DataSourceBinding binding = (DataSourceBinding) objectType.getDataSourceBinding();
        Assert.assertEquals(TAB, binding.physicalTableName);
    }

    @Test
    public void nullDbNameIsRejectedAtAssembly() {
        try {
            ExportToOntologyInDataSource.buildObjectType(null, EntityName.parse(TAB), cols());
            Assert.fail("dbName 为 null 必须在组装期即被拒绝");
        } catch (NullPointerException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("dbName"));
        }
    }

    @Test
    public void nullEntityNameIsRejectedAtAssembly() {
        try {
            ExportToOntologyInDataSource.buildObjectType(DB_NAME, null, cols());
            Assert.fail("entityName 为 null 必须在组装期即被拒绝");
        } catch (NullPointerException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("entityName"));
        }
    }

    private static DefaultOntologyObjectType build() {
        return ExportToOntologyInDataSource.buildObjectType(DB_NAME, EntityName.parse(TAB), cols());
    }

    private static List<ColumnMetaData> cols() {
        List<ColumnMetaData> cols = Lists.newArrayList();
        cols.add(new ColumnMetaData(0, "pay_id", DataType.createVarChar(64), true, false));
        cols.add(new ColumnMetaData(1, "fee", new DataType(JDBCTypes.DECIMAL, 10), false, false));
        cols.add(new ColumnMetaData(2, "create_time", new DataType(JDBCTypes.BIGINT, 20), false, true));
        return cols;
    }
}
