package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;

/**
 * 单值比较的抽象基类：承载操作数 {@code operand}。
 *
 * <p>由原 {@code ConditionalFormatRule.operand} 字段下沉而来（ordinal 3 留空不再使用）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 */
public abstract class AbstractSingleOperandComparator extends AbstractComparator {

    private static final long serialVersionUID = 1L;

    /**
     * 单值比较的操作数（数字或字符串）。
     * <p>
     * 刻意存成 String 而不是 Double：同一个字段要同时承载数值与字符串比较，
     * 而字符串指标（如「当前模式：实盘」）也要能配规则。类型转换在前端求值时按
     * {@link AbstractMetricValueType} 的档位决定。
     */
    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT)
    public String operand;
}
