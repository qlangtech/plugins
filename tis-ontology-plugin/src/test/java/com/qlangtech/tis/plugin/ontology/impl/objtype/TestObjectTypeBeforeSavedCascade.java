package com.qlangtech.tis.plugin.ontology.impl.objtype;

import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.impl.objtype.impl.primarykeysetter.PrimaryKey4OneField;
import org.junit.Assert;
import org.junit.Test;

import java.util.Optional;

/**
 * 针对线上 case：{@code ExportToOntologyInDataSource#manipuldateProcess} 导出落盘的
 * object-type XML 中 binding 缺 {@code physicalTableName}。
 *
 * <p>根因有两层，本测试各钉一层：
 * <ol>
 *   <li>{@code KeyedPluginStore.setPlugins} 的 beforeSaved 回调只触及顶层 plugin 实例，
 *       嵌套在 step（{@link ObjectTypeProfile#binding}）里的 {@link DataSourceBinding}
 *       永远收不到该回调 —— 所以保存前断言必须靠 {@code Ontology#beforeSaved} 对
 *       {@code MultiStepsSupportHost} steps 的一层级联才能通电；</li>
 *   <li>{@link DataSourceBinding#beforeSaved} 自身的非空断言（physicalTableName / dbName）。</li>
 * </ol>
 *
 * <p>导出路径复现的是「程序化组装 → setPlugins 落盘」，完全绕过表单级
 * {@code @FormField(validate = require)} 校验 —— 表单路径有校验器兜底，
 * 这条路径唯一能拦住非法数据的就是级联之后的 beforeSaved。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class TestObjectTypeBeforeSavedCascade {

    /**
     * 复现导出侧的组装形态（ dbName 有值、physicalTableName 缺失），
     * 保存前必须被级联到的断言拦下。
     */
    @Test
    public void nestedBindingWithoutPhysicalTableNameMustBeRejected() {
        OntologyObjectType objectType = buildExportGraph("order2", null);
        try {
            objectType.beforeSaved(null, Optional.empty());
            Assert.fail("嵌套 binding 缺 physicalTableName 必须在保存前被拦下，"
                    + "否则落盘后 executeQuery 会拼出 'from null'");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("physicalTableName"));
        }
    }

    @Test
    public void nestedBindingWithoutDbNameMustBeRejected() {
        OntologyObjectType objectType = buildExportGraph(null, "payinfo");
        try {
            objectType.beforeSaved(null, Optional.empty());
            Assert.fail("嵌套 binding 缺 dbName 必须在保存前被拦下");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("dbName"));
        }
    }

    /**
     * 双字段齐全：断言放行，且顶层 {@code Ontology#beforeSaved} 原有职责
     * （盖 create 时间戳）不受级联影响。
     */
    @Test
    public void fullyMaterializedBindingPassesAndStillStampsCreateTimestamp() {
        long before = System.currentTimeMillis();
        OntologyObjectType objectType = buildExportGraph("order2", "payinfo");
        objectType.beforeSaved(null, Optional.empty());
        Assert.assertTrue("beforeSaved 必须仍然盖 create 时间戳",
                objectType.getCreate() >= before);
    }

    /**
     * 按导出代码的字面形态组装对象图：Profile(binding) + Properties(cols) + Relevant(pkSetter)。
     *
     * @param dbName            可空，模拟缺失
     * @param physicalTableName 可空，模拟缺失
     */
    private static OntologyObjectType buildExportGraph(String dbName, String physicalTableName) {
        DefaultOntologyObjectType objectType = new DefaultOntologyObjectType();

        ObjectTypeProfile profile = new ObjectTypeProfile();
        profile.name = "payinfo";
        DataSourceBinding binding = new DataSourceBinding();
        binding.dbName = dbName;
        binding.physicalTableName = physicalTableName;
        profile.binding = binding;

        ObjectTypeProperties propsSetter = new ObjectTypeProperties();
        propsSetter.setCols(com.google.common.collect.Lists.newArrayList());

        ObjectTypePropertiesRelevant propRelevant = new ObjectTypePropertiesRelevant();
        PrimaryKey4OneField primaryKey = new PrimaryKey4OneField();
        primaryKey.pkField = "pay_id";
        propRelevant.pkSetter = primaryKey;

        objectType.setSteps(new OneStepOfMultiSteps[]{profile, propsSetter, propRelevant});
        return objectType;
    }
}
