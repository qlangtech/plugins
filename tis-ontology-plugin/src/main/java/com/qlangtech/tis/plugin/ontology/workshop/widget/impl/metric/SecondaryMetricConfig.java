package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

/**
 * 副指标配置（启用实现，如同比 / 环比）。
 *
 * <p>多态体系见父类 {@link AbstractSecondaryMetricConfig}：「不显示」由零字段的子类
 * {@link SecondaryMetricOff} 表达；本类只在用户显式选择启用时出现，因此
 * {@link #valueType} 带 {@code Validator.require}。
 *
 * <p>为什么单独一个类型、而不是让 {@link MetricConfig} 自嵌套：后者会让
 * {@code DescriptorsJSON} 的递归下钻无限进行（无环检测 / 无深度上限），指标卡表单直接
 * StackOverflowError。本类是 {@link MetricConfig} 的字段子集，且<b>不含</b>任何指回
 * {@code MetricConfig} 的字段，故不构成环。
 *
 * <p>副指标只有「取值 + 展示格式」，不承载条件格式化 —— 条件规则针对的是主指标值。
 * 取值类型与主指标同构：{@link AbstractMetricValueType} 两态多态（2026-12 由枚举 +
 * 平铺字段改造，ordinal 2 / 3 留空）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 */
public class SecondaryMetricConfig extends AbstractSecondaryMetricConfig {

    private static final long serialVersionUID = 1L;

    /** 副指标标签；留空时前端不显示标签，只显示数值 */
    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT)
    public String label;

    /**
     * 取值类型（string / number 两态多态）：各实现自带取值变量候选与格式化配置。
     * Java 初值 {@link NumberValueType} —— 与主指标默认档一致。
     */
    @FormField(ordinal = 1, validate = {Validator.require})
    public AbstractMetricValueType valueType = new NumberValueType();

    // ordinal 2 / 3 留空：原 valueVariable / numericFormatting 已下沉到 valueType 多态实现
    // （按 WorkshopWidget 既有约定，删字段后序位留空、不重排）

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
            // 本类自身不再有 SELECTABLE 字段：取值变量候选随 valueType 多态实现各自注册
        }

        @Override
        public String getDisplayName() {
            return "Secondary Metric Config";
        }

        @Override
        public String shortComment() {
            return "副指标（取值变量与数值格式）";
        }
    }
}
