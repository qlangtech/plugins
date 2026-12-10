package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

import java.io.Serializable;

/**
 * 条件格式化规则的比较符（由原 {@code ConditionalFormatRule.Comparator} 枚举改造而来的多态 Describable 体系）。
 *
 * <p>三类形态各自收敛到对应子类：
 * <ul>
 *   <li>单值比较 —— {@link AbstractSingleOperandComparator}，携带 {@code operand}；</li>
 *   <li>区间比较 —— {@link AbstractRangeComparator}，携带 {@code lowerBound} / {@code upperBound}；</li>
 *   <li>无操作数 —— IS_NULL / IS_NOT_NULL，直接继承本类。</li>
 * </ul>
 * 与比较符强相关的比较参数随实现走，规则行上不再出现「选了 IS_NULL 却还填着 operand」的矛盾态。
 *
 * <p>本类刻意不声明任何 {@code @FormField} 字段（字段全在中间抽象类，ordinal 各自从 0 起，
 * 见 {@code AbstractSecondaryMetricConfig} 同款取舍），也不需要自己的 .json 资源。
 *
 * <p>存量落盘迁移不考虑（2026-12 口径）：旧枚举串形态的规则行不再可读，涉及存量规则需重新配置。
 *
 * @author 百岁 (baisui@qlangtech.com)
 */
public abstract class AbstractComparator implements Describable<AbstractComparator>, Serializable {

    private static final long serialVersionUID = 1L;

    public abstract static class BasicDescriptor extends Descriptor<AbstractComparator> {
        // 本体系无 SELECTABLE 字段，不需要兜底 registerSelectOptions
    }
}
