package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * 区间比较算子的跨字段校验：两侧均为数字时下界必须小于上界。
 *
 * <p>校验挂在 Between / NotBetween 两个叶子描述符的 {@code verify()}（VERIFY 档触发，
 * {@code Descriptor#verify}），核心逻辑收敛在 {@link AbstractRangeComparator#checkBoundsOrdered}，
 * 本测试直接对它断言，无需完整 TIS 表单上下文。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public class TestComparatorBoundsOrdered {

    private final IControlMsgHandler msgHandler = Mockito.mock(IControlMsgHandler.class);
    private final Context context = Mockito.mock(Context.class);

    private boolean check(String lower, String upper) {
        BetweenComparator between = new BetweenComparator();
        between.lowerBound = lower;
        between.upperBound = upper;
        return AbstractRangeComparator.checkBoundsOrdered(
                msgHandler, context, stubPostFormVals(between), "BETWEEN");
    }

    /** 直接构造 PostFormVals 太重（需完整表单上下文），用匿名子类固定 newInstance() 返回值 */
    private static com.qlangtech.tis.extension.Descriptor.PostFormVals stubPostFormVals(
            AbstractRangeComparator instance) {
        return new com.qlangtech.tis.extension.Descriptor.PostFormVals(
                null, null, null, null, null, null) {
            @Override
            @SuppressWarnings("unchecked")
            public <T extends com.qlangtech.tis.extension.Describable> T newInstance() {
                return (T) instance;
            }
        };
    }

    @Test
    public void lowerLessThanUpperPasses() {
        Assert.assertTrue(check("0", "1000"));
        Mockito.verify(msgHandler, Mockito.never())
                .addFieldError(Mockito.any(Context.class), Mockito.any(String.class),
                        Mockito.any(String.class), Mockito.any(Object[].class));
    }

    @Test
    public void lowerGreaterThanUpperRejected() {
        Assert.assertFalse(check("1000", "0"));
        Mockito.verify(msgHandler).addFieldError(Mockito.eq(context), Mockito.eq("lowerBound"),
                Mockito.contains("必须小于上界"), Mockito.any(Object[].class));
    }

    @Test
    public void lowerEqualsUpperRejected() {
        // 开闭区间语义下 lower == upper 只在「等于」算子有意义，区间算子拒绝
        Assert.assertFalse(check("5", "5"));
    }

    @Test
    public void negativeAndDecimalBoundsPass() {
        Assert.assertTrue(check("-10.5", "0.01"));
    }

    @Test
    public void nonNumericBoundsSkipOrderCheck() {
        // 字符串指标字典序场景：任一侧不是数字则跳过数值序校验（求值侧不命中兜底）
        Assert.assertTrue(check("abc", "def"));
        Assert.assertTrue(check("1", "abc"));
        Assert.assertTrue(check("abc", "1"));
    }

    @Test
    public void notBetweenDescriptorAlsoChecks() {
        NotBetweenComparator notBetween = new NotBetweenComparator();
        notBetween.lowerBound = "9";
        notBetween.upperBound = "1";
        Assert.assertFalse(AbstractRangeComparator.checkBoundsOrdered(
                msgHandler, context, stubPostFormVals(notBetween), "NOT_BETWEEN"));
    }
}
