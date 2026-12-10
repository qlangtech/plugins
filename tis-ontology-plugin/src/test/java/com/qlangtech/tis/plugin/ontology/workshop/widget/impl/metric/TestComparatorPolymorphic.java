package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.impl.XmlFile;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@code ConditionalFormatRule.Comparator} 枚举 → 多态 Describable 体系（2026-12）的落盘契约。
 *
 * <p>探针意义：比较符与其比较参数（单值 {@code operand} / 区间 {@code lowerBound}+{@code upperBound}）
 * 强相关，参数随多态实现落盘（新形态 XML 带 {@code class} 属性标识具体实现）。
 * 存量迁移不考虑（2026-12 口径）：旧枚举串形态的规则行不再可读，涉及存量规则需重新配置。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public class TestComparatorPolymorphic {

    /**
     * 区间比较 round-trip：{@code lowerBound} / {@code upperBound} 随实现完整落盘 / 读回。
     */
    @Test
    public void polymorphicComparatorRoundTrips() {
        ConditionalFormatRule rule = new ConditionalFormatRule();
        rule.name = "亏损标红";
        BetweenComparator between = new BetweenComparator();
        between.lowerBound = "0";
        between.upperBound = "1000";
        rule.comparator = between;

        String xml = XmlFile.DEFAULT_XSTREAM.toXML(rule);
        Assert.assertTrue("新形态落盘必须带 class 属性标识具体实现",
                xml.contains(BetweenComparator.class.getName()));
        ConditionalFormatRule back = (ConditionalFormatRule) XmlFile.DEFAULT_XSTREAM.fromXML(xml);
        Assert.assertEquals("亏损标红", back.name);
        Assert.assertTrue("comparator 多态实现 round-trip 后类型保持",
                back.comparator instanceof BetweenComparator);
        Assert.assertEquals("0", ((BetweenComparator) back.comparator).lowerBound);
        Assert.assertEquals("1000", ((BetweenComparator) back.comparator).upperBound);
    }

    /**
     * 单值比较 round-trip：{@code operand} 随实现落盘，规则行上不再有平铺 operand。
     */
    @Test
    public void singleOperandComparatorRoundTrips() {
        ConditionalFormatRule rule = new ConditionalFormatRule();
        rule.name = "超阈值预警";
        LessThanComparator lessThan = new LessThanComparator();
        lessThan.operand = "0";
        rule.comparator = lessThan;

        String xml = XmlFile.DEFAULT_XSTREAM.toXML(rule);
        ConditionalFormatRule back = (ConditionalFormatRule) XmlFile.DEFAULT_XSTREAM.fromXML(xml);
        Assert.assertTrue(back.comparator instanceof LessThanComparator);
        Assert.assertEquals("0", ((LessThanComparator) back.comparator).operand);
        Assert.assertFalse("规则行上不得再落盘平铺 operand 字段",
                xml.contains("<operand>") && xml.indexOf("<operand>") < xml.indexOf("<comparator"));
    }

    /**
     * 无操作数实现（IS_NULL）round-trip：comparator 元素不带嵌套参数也能读回。
     */
    @Test
    public void noOperandComparatorRoundTrips() {
        ConditionalFormatRule rule = new ConditionalFormatRule();
        rule.name = "空值灰显";
        rule.comparator = new IsNullComparator();

        String xml = XmlFile.DEFAULT_XSTREAM.toXML(rule);
        ConditionalFormatRule back = (ConditionalFormatRule) XmlFile.DEFAULT_XSTREAM.fromXML(xml);
        Assert.assertTrue(back.comparator instanceof IsNullComparator);
    }

    /**
     * XML 缺 comparator 元素（XStream 不跑构造器 / 字段初值）由 readResolve 兜成默认实现
     * LessThanOrEqualsComparator（与旧枚举初值口径一致）。
     */
    @Test
    public void missingComparatorFallsBackToDefault() {
        String xml = "<com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.ConditionalFormatRule>"
                + "<name>r</name>"
                + "<matchMode>STANDARD</matchMode>"
                + "<order>0</order>"
                + "</com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.ConditionalFormatRule>";

        ConditionalFormatRule rule = (ConditionalFormatRule) XmlFile.DEFAULT_XSTREAM.fromXML(xml);
        Assert.assertNotNull("缺失 comparator 不得让整行读炸；由 readResolve 兜默认实现",
                rule.comparator);
        Assert.assertTrue("默认实现应是 LESS_THAN_OR_EQUALS（旧枚举初值口径）",
                rule.comparator instanceof LessThanOrEqualsComparator);
    }

    /**
     * 14 个实现全部可实例化且带 Descriptor（防 sezpoz 漏索引 / 零描述符实现混入）。
     */
    @Test
    public void everyComparatorImplHasDescriptor() throws Exception {
        Class<?>[] impls = {
                EqualsComparator.class, NotEqualsComparator.class,
                LessThanComparator.class, LessThanOrEqualsComparator.class,
                GreaterThanComparator.class, GreaterThanOrEqualsComparator.class,
                BetweenComparator.class, NotBetweenComparator.class,
                ContainsComparator.class, NotContainsComparator.class,
                StartsWithComparator.class, EndsWithComparator.class,
                IsNullComparator.class, IsNotNullComparator.class};
        for (Class<?> impl : impls) {
            Object instance = impl.getDeclaredConstructor().newInstance();
            Assert.assertTrue(impl.getSimpleName() + " 必须是 AbstractComparator 实现",
                    instance instanceof AbstractComparator);
            Descriptor<?> desc = ((AbstractComparator) instance).getDescriptor();
            Assert.assertNotNull(impl.getSimpleName() + " 必须有注册的 Descriptor（sezpoz 索引）", desc);
        }
        // 区间叶子描述符必须继承 RangeDescriptor —— 跨字段校验（下界 < 上界）收拢在其 verify() 里，
        // 叶子绕开它直接 extends BasicDescriptor 会静默丢掉这道校验
        Assert.assertTrue("BetweenComparator.DefaultDescriptor 必须继承 RangeDescriptor",
                AbstractRangeComparator.RangeDescriptor.class.isAssignableFrom(BetweenComparator.DefaultDescriptor.class));
        Assert.assertTrue("NotBetweenComparator.DefaultDescriptor 必须继承 RangeDescriptor",
                AbstractRangeComparator.RangeDescriptor.class.isAssignableFrom(NotBetweenComparator.DefaultDescriptor.class));
    }
}
