package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.pivottable;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;

/**
 * 透视表的一行度量配置 —— {@code PivotTableWidget#metrics} 的元素类
 * （{@code MULTI_DESCRIBLE_PLUGIN}，type-13），对标 Palantir Pivot Table 的
 * 「Aggregations」配置：一次可以摆多个度量，每个度量自选聚合方式与参与属性，
 * 并可起一个显示标题。
 *
 * <h3>identity 为什么是 {@code name} 而不是 {@code title}</h3>
 * type-13 的行以 identity 字段定位（落盘 / 回填 / POST 线格式里 {@code vals[identity]=item}
 * 按键合并）。{@code title} 是给用户看的，必须允许中文；而 {@code Validator.identity}
 * 的字符集（字母数字下划线减号）会把中文直接拒掉，所以两者必须拆开：
 * {@code name} 当英文标识键（可校验、唯一），{@code title} 当自由文本标题。
 *
 * <h3>name 重复的后果</h3>
 * POST 线格式按 identity 键合并，重复 name 的两行会<b>静默地后行覆盖前行</b>。
 * 防线有三道：json help 写明约束；服务端 {@code PivotTableWidget#get_data} 读到
 * 重复 name 时打 warn；表格视图里 name 列设为可点击，引导用户从编辑面板改。
 *
 * <p><b>本类不得出现类型绕回 {@code PivotMetricConfig} 的 {@code @FormField} 字段</b>
 * —— {@code DescriptorsJSON} 遍历嵌套 Describable 无环检测，自嵌套会让表单一打开就
 * StackOverflowError（先例见 {@code MetricConfig} 类注释）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 * @see com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.MetricConfig 同构先例（指标卡的度量行）
 */
public class PivotMetricConfig implements Describable<PivotMetricConfig>, Serializable,
        IPluginStore.MultiDescribleElement {

    private static final long serialVersionUID = 1L;

    public static final String KEY_NAME = "name";
    public static final String KEY_PROPERTY = "property";
    public static final String KEY_AGGREGATION = "aggregation";
    public static final String KEY_TITLE = "title";
    public static final String KEY_ORDER = "order";

    /**
     * 英文标识键；同时是子表单行的 identity（见类注释的取舍理由）。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT,
            validate = {Validator.require, Validator.identity})
    public String name;

    /**
     * 参与聚合的属性。刻意不加 {@code require}：{@link AggregationType#count} 度量不需要属性
     * （引擎 COUNT 强制 property=null，见 {@code AggregationCriteria.Metric} 构造期校验），
     * 必填会逼着用户给 count 配一个假属性。非 count 度量的必填性由取数期校验兜住。
     */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE)
    public String property;

    /**
     * 聚合方式。线格式 token 是小写常量名（sum/count/…），与前端
     * {@code PivotAggregationToken} 逐字对齐。
     */
    @FormField(ordinal = 2, type = FormFieldType.ENUM, validate = {Validator.require})
    public AggregationType aggregation = AggregationType.sum;

    /**
     * 显示标题（允许中文），对齐 Palantir 的 Aggregation title；留空回落 {@link #name}。
     */
    @FormField(ordinal = 3, type = FormFieldType.INPUTTEXT)
    public String title;

    /**
     * 度量间的显示顺序。子表单支持拖拽排序（见描述符的 {@code isEnableRowDragDrop}）。
     * <p>必须有这个字段：type-13 的 POST 线格式是 {@code vals[identity]=item} 的 map 而非数组，
     * 行顺序在回传时会丢，靠 order 还原（先例 {@code MetricConfig#order}）。
     */
    @FormField(ordinal = 4, type = FormFieldType.INT_NUMBER)
    public Integer order = 0;

    /**
     * 聚合方式 → 可下推的数据库聚合函数。
     * {@code count} 恒映射 {@link AggregationFunc#COUNT}（COUNT(*)，不接受 property）；
     * {@code cardinality} 映射 {@link AggregationFunc#APPROX_CARDINALITY}
     * （MySQL 方言回退精确 COUNT(DISTINCT)）。
     */
    public AggregationFunc toAggregationFunc() {
        return switch (this.aggregation) {
            case sum -> AggregationFunc.SUM;
            case count -> AggregationFunc.COUNT;
            case avg -> AggregationFunc.AVG;
            case min -> AggregationFunc.MIN;
            case max -> AggregationFunc.MAX;
            case cardinality -> AggregationFunc.APPROX_CARDINALITY;
        };
    }

    /**
     * 有效显示标题：{@link #title} 优先，留空回落 {@link #name}。
     */
    public String displayTitle() {
        return StringUtils.isNotBlank(this.title) ? this.title : this.name;
    }

    /**
     * XStream 反序列化不跑构造器与字段初值：早于字段新增落盘的行里枚举 / Integer 可能缺失，补默认值。
     */
    private Object readResolve() {
        if (this.aggregation == null) {
            this.aggregation = AggregationType.sum;
        }
        if (this.order == null) {
            this.order = 0;
        }
        return this;
    }

    @Override
    public String identityValue() {
        return this.name;
    }

    @TISExtension
    public static class DefaultDescriptor
            extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<PivotMetricConfig> {

        public DefaultDescriptor() {
            super();
            // SELECTABLE 字段必须注册候选（哪怕是空表），否则 DescriptorsJSON#getSelectOptions
            // 抛异常、整个表单打不开。真实候选由宿主的 valueChangePipe 逐行回填
            // （objectSetVar → metrics[].property）。
            this.registerSelectOptions(KEY_PROPERTY, Collections::emptyList);
        }

        @Override
        public String getDisplayName() {
            return "Pivot Metric Config";
        }

        @Override
        public String shortComment() {
            return "度量";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // width 是百分比，合计 100；至少一列可点击（框架硬要求，点开行编辑面板）
            return Lists.newArrayList(
                    new ColConfig(KEY_NAME, 25).setClickable(),
                    new ColConfig(KEY_PROPERTY, 30),
                    new ColConfig(KEY_AGGREGATION, 20),
                    new ColConfig(KEY_TITLE, 25));
        }

        @Override
        protected RowDragDropCfg isEnableRowDragDrop() {
            // 度量的展示顺序由用户拖拽决定，拖完写回 order 字段
            return new RowDragDropCfg(true, KEY_ORDER);
        }
    }

    /**
     * 聚合方式。小写常量名 = 线格式 token；中文说明走 shortComment（不写 json enum）。
     */
    public enum AggregationType implements DescriptorUseableShortComment {
        sum("求和"), count("计数"), avg("平均值"), min("最小值"), max("最大值"), cardinality("基数");

        public final String label;

        AggregationType(String label) {
            this.label = label;
        }

        @Override
        public String shortComment() {
            return this.label;
        }
    }
}
