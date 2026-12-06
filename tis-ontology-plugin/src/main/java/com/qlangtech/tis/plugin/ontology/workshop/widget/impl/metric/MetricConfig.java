package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * 单个指标配置 —— 指标卡里一个指标就是一行的元素（{@code MULTI_DESCRIBLE_PLUGIN}）。
 *
 * <p>{@code label} 是子表单行的 identity：它既是用户可见的指标标题，也是行在落盘/回填时的定位键，
 * 因此设为必填。刻意不加 {@link Validator#identity} —— 它的字符集限制会把中文标签直接拒掉。
 *
 * <p><b>本类不得出现类型为 {@code MetricConfig}（或经任何路径绕回 {@code MetricConfig}）的
 * {@code @FormField} 字段。</b> {@code DescriptorsJSON} 遍历嵌套 Describable 时没有环检测、
 * 也没有深度上限，自嵌套会让指标卡的表单一打开就 StackOverflowError。
 * 副指标用<b>另一个类型</b> {@link AbstractSecondaryMetricConfig} 承载（字段结构是它的子集，
 * 但它不再含副指标字段，故不构成环）。
 *
 * <p>副指标改为 off / 启用两态多态（见 {@link AbstractSecondaryMetricConfig}），不再有
 * {@code showSecondaryMetric} 布尔开关。时间序列可视化只在卡片布局下支持，已下移到
 * {@link CardLayout#visualization}，本类不再承载。
 *
 * <h3>valueType 多态化（2026-12）</h3>
 * 原 {@code ValueType} 枚举 + 平铺的 {@code valueVariable}/{@code numericFormatting}
 * 三字段改为单个多态字段 {@link #valueType}（{@link AbstractMetricValueType} 两实现）：
 * 字符串 / 数值各自携带自己的取值变量候选与（数值档的）格式化配置 —— 三者的强相关性
 * 在结构上不可再拆散。ordinal 3 / 4 留空（按 WorkshopWidget 既有约定，删字段后不重排）；
 * 旧元素由 {@code WorkshopWidgetStore} 的 omitField 兜底。
 *
 * @author 百岁 (baisui@qlangtech.com)
 */
public class MetricConfig implements Describable<MetricConfig>, Serializable,
        IPluginStore.MultiDescribleElement {

    private static final long serialVersionUID = 1L;

    public static final String KEY_VALUE_TYPE = "valueType";

    /** 指标标签；同时是子表单行的 identity */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT,
            validate = {Validator.require})
    public String label;

    @FormField(ordinal = 1, type = FormFieldType.TEXTAREA)
    public String description;

    /**
     * 取值类型（string / number 两态多态）：各实现自带取值变量候选与格式化配置。
     * Java 初值 {@link NumberValueType} —— 数值指标是主场景。
     */
    @FormField(ordinal = 2, validate = {Validator.require})
    public AbstractMetricValueType valueType = new NumberValueType();

    /**
     * 条件格式化规则，由子表单结构化管理，按列表顺序求值、首条命中生效。
     */
    @FormField(ordinal = 5, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN, desClazz = ConditionalFormatRule.class)
    public List<ConditionalFormatRule> conditionalFormatting = new ArrayList<>();

    // ordinal 3 / 4 留空：原 valueVariable / numericFormatting 已下沉到 valueType 多态实现
    // ordinal 6 / 7 留空：原 showVisualization / visualization 已下移到 CardLayout.visualization
    // ordinal 8 留空：原 showSecondaryMetric 布尔开关已由 secondaryMetric 的 off 子类取代
    // （按 WorkshopWidget 既有约定，删字段后序位留空、不重排）

    /**
     * 副指标配置（off / 启用两态多态，见 {@link AbstractSecondaryMetricConfig}）。
     * <p>
     * 类型是 {@link AbstractSecondaryMetricConfig} 而不是本类 —— 见类注释里「不得自引用」的约束。
     */
    @FormField(ordinal = 9, validate = {Validator.require})
    public AbstractSecondaryMetricConfig secondaryMetric = new SecondaryMetricOff();

    /**
     * 指标间的显示顺序。子表单支持拖拽排序（见描述符的 {@code isEnableRowDragDrop}），
     * 前端读取时按本字段升序排序。
     */
    @FormField(ordinal = 10,type = FormFieldType.INT_NUMBER)
    public Integer order = 0;

    /**
     * XStream 反序列化不跑构造器与字段初值：早于本次改造落盘的指标行里
     * {@code secondaryMetric} / {@code valueType} 可能整个缺失，补默认值，避免前端渲染时 NPE。
     */
    private Object readResolve() {
        if (this.secondaryMetric == null) {
            this.secondaryMetric = new SecondaryMetricOff();
        }
        if (this.conditionalFormatting == null) {
            this.conditionalFormatting = new ArrayList<>();
        }
        if (this.valueType == null) {
            this.valueType = new NumberValueType();
        }
        return this;
    }

    @Override
    public String identityValue() {
        return this.label;
    }

    @TISExtension
    public static class DefaultDescriptor extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<MetricConfig> {

        public DefaultDescriptor() {
            super();
            // 本类自身不再有 SELECTABLE 字段：取值变量候选随 valueType 多态实现各自注册
            // （StringValueType / NumberValueType 的 descriptor）
        }

        @Override
        public String getDisplayName() {
            return "Metric Config";
        }

        @Override
        public String shortComment() {
            return "指标";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // width 是百分比（见前端 MultiChildViewDescriptor.colWidth），三列合计 100。
            // ⚠️ valueType 不做列：type-13 表格的 cellText 对嵌套 Describable 字段取不到值
            // （见前端 MultiChildViewDescriptor#cellText），渲染恒为空串；类型摘要在编辑面板里看。
            return Lists.newArrayList(
                    new ColConfig("label", 35).setClickable(),
                    new ColConfig("description", 40),
                    new ColConfig("order", 25));
        }

        @Override
        protected RowDragDropCfg isEnableRowDragDrop() {
            // 指标的展示顺序由用户拖拽决定
            return new RowDragDropCfg(true, "order");
        }
    }
}
