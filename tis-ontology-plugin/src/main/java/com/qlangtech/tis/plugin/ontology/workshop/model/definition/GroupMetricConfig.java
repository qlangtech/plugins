package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.List;

/**
 * {@link ObjectSetGroupByConfig} 的 {@code metrics}（{@code MULTI_DESCRIBLE_PLUGIN}）中的
 * <b>单行指标</b>：对上游对象集的某一属性做一种聚合，结果行里以 {@link #alias} 为列键名。
 * 语义等价 SQL 片段 {@code aggType(aggCol) as alias}。
 *
 * <h3>为什么 identity 是 {@link #alias}</h3>
 * 前端以 identity 字段的<b>值</b>作 {@code descVal.vals} 的 key，同值即<b>静默覆盖</b>
 * （先例 {@link ObjectSetFilterConfig} 的类注释）。alias 同时是结果行的列键名，天然唯一，
 * 重复 alias 在保存期由 {@link ObjectSetGroupByConfig#validateMetricRows} 拒绝。
 *
 * <h3>为什么 {@link #aggCol} 不挂 {@code require}</h3>
 * {@code count} 不聚合任何属性（{@code COUNT(*)}），配了也被忽略 —— 逼用户给每个 count 行
 * 配一个假属性比「留空」更糟。非 count 行的必填由
 * {@link ObjectSetGroupByConfig#validateMetricRows} 在保存期兜（口径同
 * {@code PivotMetricConfig.property}：count 配置了也被忽略）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/6
 * @see ObjectSetGroupByConfig
 */
public class GroupMetricConfig implements Describable<GroupMetricConfig>,
        IPluginStore.MultiDescribleElement {

    public static final String KEY_ALIAS = "alias";
    public static final String KEY_AGGREGATION_TYPE = "aggregationType";
    public static final String KEY_AGG_COL = "aggCol";

    /**
     * 结果行的列键名（RowMap 键 / 前端列 key）。不进 SQL（聚合列的 SQL 别名是位置槽位
     * {@code m{i}}，别名重映射在本类与 {@code ObjectSetVariable} 的重映射处完成）。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT
            , validate = {Validator.require, Validator.identity})
    public String alias;

    /**
     * 聚合方式，复用单值算子 {@link ObjectSetAggregationConfig.AggregationType} 的同一份枚举
     * （label/中文说明单一出处）。下推映射见 {@link #toAggregationFunc()}。
     */
    @FormField(ordinal = 1, type = FormFieldType.ENUM, validate = {Validator.require})
    public ObjectSetAggregationConfig.AggregationType aggregationType;

    /**
     * 聚合作用的属性名。候选由宿主级联管道供给
     * （{@code valueChangePipe("objectSetVariableId", ..., "metrics[].aggCol")}），本类自己
     * 看不到宿主字段（元组行的校验上下文里没有兄弟字段的值），所以声明 SELECTABLE。
     * count 行可留空（见类注释）。
     */
    @FormField(ordinal = 2, type = FormFieldType.SELECTABLE)
    public String aggCol;

    @Override
    public String identityValue() {
        return this.alias;
    }

    /** 是否 COUNT(*) —— 不接受聚合属性 */
    public boolean isCount() {
        return this.aggregationType == ObjectSetAggregationConfig.AggregationType.count;
    }

    /**
     * 聚合属性（trim 后；空白归 null）。构造 criteria 与别名重映射两端共用本口径，
     * 保证 {@code metricIndex} 查得到槽位。
     */
    public String metricProperty() {
        return StringUtils.trimToNull(this.aggCol);
    }

    /**
     * 映射到数据库端聚合下推的函数枚举（{@code AggregationCriteria.addMetric} 的入参）。
     *
     * <p>委托给 {@link ObjectSetAggregationConfig.AggregationType#toAggregationFunc()}——
     * 映射的唯一出处已上收到枚举本身（消费方：本类的分组下推与
     * {@code VariableComputationService} 的标量聚合下推），穷尽 switch 在枚举上保证
     * 新增常量时编译报错。
     */
    public AggregationFunc toAggregationFunc() {
        return this.aggregationType.toAggregationFunc();
    }

    @TISExtension
    public static class DefaultDescriptor extends
            MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<GroupMetricConfig> {

        public DefaultDescriptor() {
            super();
            // SELECTABLE 字段必须在 descriptor 上登记候选来源，否则整张表单打不开
            // （先例 ObjectSetFilterConfig.DefaultDescriptor）。真实候选由宿主
            // ObjectSetGroupByConfig 的级联管道在渲染期回填（"metrics[].aggCol"）。
            this.registerSelectOptions(KEY_AGG_COL, Collections::emptyList);
        }

        @Override
        public String getDisplayName() {
            return "Group Metric";
        }

        @Override
        public String shortComment() {
            return "分组指标";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // Table 视图要求至少一列 clickable（getExtractProps 会校验），否则用户无法打开行编辑面板
            return Lists.newArrayList(//
                    new ColConfig(KEY_ALIAS, 30).setClickable()//
                    , new ColConfig(KEY_AGGREGATION_TYPE, 30)//
                    , new ColConfig(KEY_AGG_COL));
        }

        @Override
        public int maxHeight() {
            return 300;
        }
    }
}
