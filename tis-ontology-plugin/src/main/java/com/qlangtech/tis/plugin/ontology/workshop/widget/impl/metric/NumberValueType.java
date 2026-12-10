package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.NumericFormatting;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.AbstractNumericFormatting;

/**
 * 指标取值类型：数值实现。取值变量候选只列 NUMERIC 档，并承载
 * {@link AbstractNumericFormatting} 数值格式化（off / 启用两态多态）——
 * 这是它与 {@link StringValueType} 的全部差异，也是「valueType 与 numericFormatting
 * 强相关」这层语义的结构化表达。
 *
 * <p>多态体系见父类 {@link AbstractMetricValueType}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class NumberValueType extends AbstractMetricValueType {

    private static final long serialVersionUID = 1L;

    /**
     * 数值格式化（off / 启用两态多态）；只有数值类型承载它。
     */
    @FormField(ordinal = 1, validate = {Validator.require})
    public AbstractNumericFormatting numericFormatting = new NumericFormatting();

    /**
     * XStream 反序列化不跑构造器与字段初值：早于字段新增落盘的行里可能缺失，补默认值。
     */
    private Object readResolve() {
        if (this.numericFormatting == null) {
            this.numericFormatting = new NumericFormatting();
        }
        return this;
    }

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
            // 覆盖基类兜底：数值档变量候选（带「配置」hyperlink creator），均惰性构建
            this.registerSelectOptions(KEY_VALUE_VARIABLE,
                    WidgetOptionHelper.getFieldRefConfig(VariableType.NUMERIC));
        }

        @Override
        public String getDisplayName() {
            return "Number";
        }

        @Override
        public String shortComment() {
            return "数值变量（含数值格式化）";
        }
    }
}
