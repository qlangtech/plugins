package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.impl.XmlFile;
import com.qlangtech.tis.plugin.ontology.workshop.model.NumericFormatting;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore;
import com.thoughtworks.xstream.converters.Converter;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * {@code MetricConfig.valueType} 枚举 → 多态（2026-12）的落盘迁移契约。
 *
 * <p>探针意义：同名字段换类型（枚举串 → Describable）是 XStream 兼容性的灰色地带，
 * 这里用真实反序列化钉住行为 —— 旧指标行必须能读进来（不抛 UnknownFieldException /
 * ConversionException），否则整个 module 加载直接失败。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class TestMetricValueTypePolymorphicMigration {

    @BeforeClass
    public static void registerOmitFields() throws Exception {
        // omitField / LegacyEnumShapeConverter 注册挂在 WorkshopWidgetStore 的 static 块上，
        // 生产链路经 store 加载；独立跑本测试必须显式触发，否则缺注册、旧元素会当成未知字段炸出来
        Class.forName(WorkshopWidgetStore.class.getName());
        // 回归守卫：LegacyEnumShapeConverter 的注册优先级必须压过 TISCompositConvert
        // （本 XStream 版本 PRIORITY_VERY_HIGH=10000，见 WorkshopWidgetStore 静态块注释），
        // 否则旧枚举串直接在「无法构造抽象类型」上炸出 ConversionException。
        Converter lookedUp = XmlFile.DEFAULT_XSTREAM.getConverterLookup()
                .lookupConverterForType(AbstractMetricValueType.class);
        Assert.assertTrue("旧枚举形态的读侧转换器必须被命中（注册优先级被 TISCompositConvert 压住 = 回归）",
                lookedUp instanceof AbstractMetricValueType.LegacyEnumShapeConverter);
    }

    /**
     * 新形态 round-trip：多态实现（含数值格式化）随指标行完整落盘 / 读回。
     */
    @Test
    public void polymorphicValueTypeRoundTrips() {
        MetricConfig metric = new MetricConfig();
        metric.label = "今日订单数";
        NumberValueType numberType = new NumberValueType();
        numberType.numericFormatting = new NumericFormatting();
        metric.valueType = numberType;

        String xml = XmlFile.DEFAULT_XSTREAM.toXML(metric);
        MetricConfig back = (MetricConfig) XmlFile.DEFAULT_XSTREAM.fromXML(xml);
        Assert.assertEquals("今日订单数", back.label);
        Assert.assertTrue("valueType 多态实现 round-trip 后类型保持",
                back.valueType instanceof NumberValueType);
        Assert.assertEquals("取值变量随实现落盘读回", numberType.valueVariable,
                ((NumberValueType) back.valueType).valueVariable);
        Assert.assertNotNull("数值格式化随实现一起落盘",
                ((NumberValueType) back.valueType).numericFormatting);
    }

    /**
     * 存量枚举形态（改造前落盘的指标行）：{@code <valueType>NUMBER</valueType>} 旧枚举串
     * 撞上同名多态字段、{@code <valueVariable>} 等已删字段，都不得让整行读炸；
     * 缺失的 valueType 由 readResolve 兜成默认实现（NumberValueType）。
     */
    @Test
    public void legacyEnumShapeStillLoads() {
        String xml = "<com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.MetricConfig>"
                + "<label>销售额</label>"
                + "<description>d</description>"
                + "<valueType>NUMBER</valueType>"
                + "<valueVariable>orders</valueVariable>"
                + "<order>2</order>"
                + "</com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.MetricConfig>";

        MetricConfig metric = (MetricConfig) XmlFile.DEFAULT_XSTREAM.fromXML(xml);
        Assert.assertEquals("销售额", metric.label);
        Assert.assertNotNull("旧枚举串不得让整行读炸；valueType 由 readResolve 兜默认实现",
                metric.valueType);
        Assert.assertTrue("默认实现应是数值档（Java 初值口径）",
                metric.valueType instanceof NumberValueType);
        Assert.assertEquals("2", String.valueOf(metric.order));
    }

    /**
     * 存量 STRING 档：LegacyEnumShapeConverter 按旧枚举串还原对应实现，
     * 字符串指标不得静默漂成数值档（这是转换器优于 addDefaultImplementation 的原因）。
     */
    @Test
    public void legacyStringEnumKeepsItsKind() {
        String xml = "<com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.MetricConfig>"
                + "<label>状态文本</label>"
                + "<valueType>STRING</valueType>"
                + "</com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.MetricConfig>";

        MetricConfig metric = (MetricConfig) XmlFile.DEFAULT_XSTREAM.fromXML(xml);
        Assert.assertTrue("旧 STRING 档必须还原为字符串实现，不得静默漂成数值档",
                metric.valueType instanceof StringValueType);
    }

    /**
     * 副指标行同款：旧四字段形态读入新两字段类，valueType 兜默认。
     */
    @Test
    public void legacySecondaryMetricShapeStillLoads() {
        String xml = "<com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.SecondaryMetricConfig>"
                + "<label>较上期</label>"
                + "<valueType>STRING</valueType>"
                + "<valueVariable>last_period</valueVariable>"
                + "</com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.SecondaryMetricConfig>";

        SecondaryMetricConfig secondary = (SecondaryMetricConfig)
                XmlFile.DEFAULT_XSTREAM.fromXML(xml);
        Assert.assertEquals("较上期", secondary.label);
        Assert.assertTrue("副指标旧 STRING 档同样按枚举串还原", secondary.valueType instanceof StringValueType);
    }
}
