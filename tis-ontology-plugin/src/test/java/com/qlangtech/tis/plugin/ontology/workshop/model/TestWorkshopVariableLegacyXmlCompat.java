package com.qlangtech.tis.plugin.ontology.workshop.model;

import com.qlangtech.tis.extension.impl.XmlFile;
import com.qlangtech.tis.plugin.ontology.workshop.enums.RecomputeBehavior;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.StaticConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.StringVariable;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

/**
 * {@link WorkshopVariable#lazyLoading} 字段删除后的存量 XML 兼容锚点测试。
 *
 * <p>{@code lazyLoading} 已废弃（2026-11）并从 {@link WorkshopVariable} 删除，但
 * 存量变量 XML（{@code ontology/{domain}/workshop/{module}/variables/{name}.xml}）中
 * 可能残留 {@code <lazyLoading>} 节点 —— XStream 反序列化对配置节点是严格口径，
 * 缺字段会抛 UnknownFieldException，导致整份变量配置打不开。兜底是
 * {@link WorkshopVariable} 静态块里向 {@link XmlFile#DEFAULT_XSTREAM} 注册的
 * {@code omitField}。
 *
 * <p>本测试同时实证两件事：
 * <ol>
 *   <li>omitField 按「字段声明类」（这里是基类）注册对<b>子类实例的反序列化</b>同样生效 ——
 *       含 legacy 节点的 {@link StringVariable} XML 必须能正常读出</li>
 *   <li>序列化回写不再产出 {@code <lazyLoading>} 节点（存量落盘自然净化）</li>
 * </ol>
 *
 * <p>不依赖 TIS 运行时（无需 --add-opens / descriptor 扫描）：omitField 注册在
 * {@link WorkshopVariable} 类加载时的静态块里，直接用 {@link XmlFile#DEFAULT_XSTREAM}
 * 做 unmarshal / marshal 即可验证兼容行为。
 */
public class TestWorkshopVariableLegacyXmlCompat {

    /**
     * 存量落盘形态：变量走 KeyedPluginStore 每变量一个 XML，根节点是具体子类 FQCN 的
     * 简化元素（XStream 别名），基类四个字段 + definitionConfig 以 impl 类名嵌套。
     * {@code <lazyLoading>} 是删除前落盘的存量节点。
     */
    private static final String LEGACY_VARIABLE_XML = //
            "<com.qlangtech.tis.plugin.ontology.workshop.model.variable.StringVariable>\n" //
                    + "  <name>legacy_var</name>\n" //
                    + "  <recomputeBehavior>AUTOMATIC</recomputeBehavior>\n" //
                    + "  <lazyLoading>false</lazyLoading>\n" //
                    + "  <definitionConfig class=\"com.qlangtech.tis.plugin.ontology.workshop.model.definition.StaticConfig\">\n" //
                    + "    <value>hello</value>\n" //
                    + "  </definitionConfig>\n" //
                    + "</com.qlangtech.tis.plugin.ontology.workshop.model.variable.StringVariable>";

    @Test
    public void legacyLazyLoadingNodeIsIgnoredOnUnmarshal() throws Exception {
        StringVariable variable = (StringVariable) XmlFile.DEFAULT_XSTREAM.fromXML(LEGACY_VARIABLE_XML);
        // legacy 节点被忽略而不是报错，其余字段正常读出
        org.junit.Assert.assertEquals("legacy_var", variable.name);
        org.junit.Assert.assertEquals("AUTOMATIC", variable.recomputeBehavior.name());
        StaticConfig staticConfig = (StaticConfig) variable.definitionConfig;
        org.junit.Assert.assertEquals("hello", staticConfig.value);
    }

    @Test
    public void marshalledOutputNoLongerWritesLazyLoadingNode() throws Exception {
        StringVariable variable = new StringVariable();
        variable.name = "fresh_var";
        variable.recomputeBehavior = RecomputeBehavior.AUTOMATIC;

        java.io.StringWriter out = new java.io.StringWriter();
        XmlFile.DEFAULT_XSTREAM.marshal(variable, new com.thoughtworks.xstream.io.xml.CompactWriter(out));
        String xml = out.toString();

        org.junit.Assert.assertFalse("序列化产物不应再含 lazyLoading 节点：" + xml,
                xml.contains("lazyLoading"));
    }
}
