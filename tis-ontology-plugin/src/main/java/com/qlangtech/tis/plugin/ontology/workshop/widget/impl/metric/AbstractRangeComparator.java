package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import org.apache.commons.lang.StringUtils;

/**
 * 区间比较的抽象基类：承载下界 / 上界。
 *
 * <p>由原 {@code ConditionalFormatRule.lowerBound} / {@code upperBound} 字段下沉而来
 * （ordinal 4 / 5 留空不再使用）。两个字段均 {@link Validator#require 必填}：
 * <ul>
 *   <li>两侧都不限 —— 应改用 {@code ConditionalFormatRule.matchMode = ALWAYS} 的兜底规则；</li>
 *   <li>只限一侧 —— 应改用对应的单值比较算子（如 {@code LessThanOrEqualsComparator} /
 *       {@code GreaterThanComparator}）。</li>
 * </ul>
 * 区间算子带空界属于冗余表达态，校验期直接拦掉。
 *
 * <p>两侧都是数字时还要求 <b>下界 &lt; 上界</b>：跨字段校验收拢在本类的嵌套描述符
 * {@link RangeDescriptor#verify} 里（VERIFY 档触发），各叶子描述符继承
 * {@code RangeDescriptor} 即自动生效，无须各自覆写；任一侧不是数字则跳过该数值序
 * 校验（字符串指标的字典序场景，序合法性由前端求值时的不命中兜底）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 */
public abstract class AbstractRangeComparator extends AbstractComparator {

    private static final long serialVersionUID = 1L;

    /** 区间下界（必填）。 */
    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String lowerBound;

    /** 区间上界（必填）。 */
    @FormField(ordinal = 1, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String upperBound;

    /**
     * 区间比较叶子描述符的公共基类：把「下界必须小于上界」的跨字段校验收拢在这里，
     * 叶子 {@code DefaultDescriptor} 只需 extends 本类，不再各自覆写 {@code verify()}。
     */
    public abstract static class RangeDescriptor extends BasicDescriptor {
        @Override
        protected final boolean validateAll(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            return this.verify(msgHandler, context, postFormVals);
        }

        @Override
        protected final boolean verify(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            return checkBoundsOrdered(msgHandler, context, postFormVals, getDisplayName());
        }
    }

    /**
     * 跨字段校验：两侧都可解析为数字时，下界必须小于上界。
     *
     * @return true 代表校验通过
     */
    static boolean checkBoundsOrdered(IControlMsgHandler msgHandler, Context context,
                                      Descriptor.PostFormVals postFormVals, String displayName) {
        AbstractRangeComparator range = postFormVals.newInstance();
        Double lower = parseNum(range.lowerBound);
        Double upper = parseNum(range.upperBound);
        if (lower == null || upper == null) {
            // 任一侧不是数字（字符串指标字典序场景）不施加数值序校验
            return true;
        }
        if (lower >= upper) {
            msgHandler.addFieldError(context, "lowerBound",
                    "[{0}] 的下界（{1}）必须小于上界（{2}）", displayName, range.lowerBound, range.upperBound);
            return false;
        }
        return true;
    }

    private static Double parseNum(String val) {
        if (StringUtils.isBlank(val)) {
            return null;
        }
        try {
            return Double.parseDouble(val.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
