package com.qlangtech.tis.plugin.ontology.impl.action;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.IPropertyType;
import com.qlangtech.tis.extension.impl.PropValRewrite;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.InputTextWidget;
import com.qlangtech.tis.runtime.module.misc.FormVaildateType;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.AttrValMap;
import org.apache.commons.collections.MapUtils;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;

/**
 * 运行时扁平表单（按 domain + actionName 参数化生成的 {@code XxxActionForm}）的执行链路
 * 回归测试。
 *
 * <p>生成类不在 Sezpoz 编译期索引里，{@code TIS.get().getDescriptor(impl)} 永远反查不到，
 * 因此执行期必须「由调用方显式传入 descriptor」（{@link AttrValMap#parseDescribableMap(Optional,
 * JSONObject, Descriptor, com.qlangtech.tis.extension.impl.PropValRewrite)}）。
 * 本用例把这条链路端到端钉住：生成源码可编译 → 显式 descriptor 解析 → 校验 → 实例化 → 取字段值。
 *
 * <p>同时覆盖生成源码里的两处易错点：
 * <ul>
 *   <li>domain 的 extra-props key 必须是 {@code OntologyDomain.NAME_ONTOLOGY_DOMAIN}
 *       （写成 {@code ONTOLOGY_DOMAIN} 会拼进 HeteroEnum 的 toString，且 {@code $1} 会被 GString 插值）；</li>
 *   <li>生成类必须覆写 {@code getDescriptor()}，否则执行链路上的
 *       {@code Objects.requireNonNull(plugin.getDescriptor())} 会拿到 null。</li>
 * </ul>
 */
public class TestActionFormDescriptorBuilder {

    @Test
    public void testExplicitDescriptorRoundTrip() throws Exception {
        OntologyPluginMeta meta = OntologyPluginMeta.create(Ontology.OntologyEnum.Action, "temp_exec_domain")
                .setPluginIdVal("temp_action");
        final String propertyPriority = "newPriority";
        ActionParameterConfig param = new ActionParameterConfig();
        param.parameterId = propertyPriority;
        param.displayName = "新优先级";
        param.order = 0;
        PrimitiveDataType dataType = new PrimitiveDataType();
        dataType.widgetType = new InputTextWidget();
        dataType.required = true;
        param.dataType = dataType;

        ActionParameters params = new ActionParameters();
        params.parameters = new ArrayList<>();
        params.parameters.add(param);

        Descriptor<?> formDesc = ActionFormDescriptorBuilder.buildDescriptor(meta, params);
        Assert.assertNotNull("descriptor must be built", formDesc);
        Assert.assertEquals(
                "com.qlangtech.tis.plugin.ontology.impl.temp_exec_domain.action.TempActionActionForm",
                formDesc.getId());


        Map<String, IPropertyType> propertyTypes = formDesc.getPropertyTypes(false);

        Assert.assertTrue("propertyTypes can not be empty", MapUtils.isNotEmpty(propertyTypes));
        Assert.assertNotNull(propertyTypes.get(propertyPriority));

        //
        JSONObject body = JSONObject.parseObject("""
                {"impl":"com.qlangtech.tis.plugin.ontology.impl.temp_exec_domain.action.TempActionActionForm",
                 "vals":{"newPriority":{"_primaryVal":"P1"}}}
                """);

        AttrValMap attrVals = AttrValMap.parseDescribableMap(
                Optional.empty(), body, formDesc, PropValRewrite.dftRewrite(), java.util.function.Function.identity());
        Assert.assertSame(formDesc, attrVals.descriptor);

        DefaultContext context = new DefaultContext();
        IControlMsgHandler msgHandler = Mockito.mock(IControlMsgHandler.class);
        Descriptor.PluginValidateResult result = attrVals.validateWithScope(
                msgHandler, context, 0, 0, FormVaildateType.STRICT);
        Assert.assertTrue("must be valid", result.isValid());

        Describable<?> instance = result.newInstance();
        Assert.assertNotNull(instance);
        Assert.assertEquals(
                "com.qlangtech.tis.plugin.ontology.impl.temp_exec_domain.action.TempActionActionForm",
                instance.getClass().getName());
        Assert.assertEquals("P1", instance.getClass().getField("newPriority").get(instance));
        Assert.assertNotNull("生成的类必须有自带 descriptor 兜底", instance.getDescriptor());
    }

    /**
     * 生成类命名契约：包名 = {@code …impl.<domain>.action}，类名 = PascalCase(actionName)
     * + {@code ActionForm}。{@code Validator.identity} 允许连字符与数字开头，
     * 清洗规则一并钉住。
     */
    @Test
    public void testFormClassNameDerivation() {
        Assert.assertEquals(
                "com.qlangtech.tis.plugin.ontology.impl.order.action.ChartxyDailyReportCreateActionForm",
                ActionFormDescriptorBuilder.resolveFormClassName("order", "chartxy_daily_report_create"));
        // 连字符与下划线同为分隔符
        Assert.assertEquals("ChartxyDailyReportCreateActionForm"
                , ActionFormDescriptorBuilder.resolveClassName("chartxy-daily_report-create"));
        // 混用大小写的段只抬首字母，其余保持原样
        Assert.assertEquals("MyReportActionForm", ActionFormDescriptorBuilder.resolveClassName("myReport"));
        // domain / actionName 数字开头（identity 校验器允许）补前缀兜底成合法 Java 标识符
        Assert.assertEquals(
                "com.qlangtech.tis.plugin.ontology.impl._2026domain.action.Action2026ReportActionForm",
                ActionFormDescriptorBuilder.resolveFormClassName("2026domain", "2026_report"));
        try {
            ActionFormDescriptorBuilder.resolveClassName("");
            Assert.fail("空 actionName 必须拒绝");
        } catch (IllegalArgumentException e) {
            // expected
        }
    }

    /**
     * 落盘态执行链路（{@code loadDescriptorFromDisk}）：writeToDisk 落盘的产物必须能读回还原，
     * getId 等于生成类 FQCN；且编译结果按内容哈希缓存 —— 第二次读取返回<b>同一实例</b>
     * （命中缓存、不再重编译）。落盘位置由 {@code data.dir} 系统属性决定，结束时删测试 domain 目录。
     */
    @Test
    public void testLoadDescriptorFromDiskRoundTripAndCache() throws Exception {
        final String domain = "test_loaddisk_domain";
        final String actionName = "temp_load_action";
        File testDomainDir = null;
        try {
            OntologyPluginMeta meta = OntologyPluginMeta.create(Ontology.OntologyEnum.Action, domain)
                    .setPluginIdVal(actionName);
            ActionFormDescriptorBuilder.writeToDisk(meta, singleTextParam("newPriority", "新优先级"));

            File formDir = Ontology.OntologyEnum.Action.storeKeyGetter
                    .getAssistRootDir(domain, Optional.of(ActionFormDescriptorBuilder.KEY_FORM_SUB_DIR));
            // <domainDir>/action-type/form → 上两层即 domain 目录
            testDomainDir = formDir.getParentFile().getParentFile();

            String impl = ActionFormDescriptorBuilder.resolveFormClassName(domain, actionName);
            Descriptor<?> first = ActionFormDescriptorBuilder.loadDescriptorFromDisk(domain, actionName);
            Assert.assertNotNull("落盘产物必须能读回还原", first);
            Assert.assertEquals(impl, first.getId());
            Assert.assertTrue("还原后的 descriptor 字段不能为空",
                    MapUtils.isNotEmpty(first.getPropertyTypes(false)));

            // 第二次调用命中内容哈希缓存：同一实例（无重编译）
            Descriptor<?> second = ActionFormDescriptorBuilder.loadDescriptorFromDisk(domain, actionName);
            Assert.assertSame("第二次读取必须命中缓存返回同一 descriptor 实例", first, second);
        } finally {
            org.apache.commons.io.FileUtils.deleteQuietly(testDomainDir);
        }
    }

    /**
     * 产物缺失（存量 Action 未落盘）必须抛 {@link IllegalStateException} 且消息含 groovy 路径 ——
     * 强一致语义：不回退现场推导，提示重新保存 Action。
     */
    @Test
    public void testLoadFromDiskThrowsWhenArtifactMissing() throws Exception {
        final String domain = "test_loaddisk_missing_domain";
        File testDomainDir = null;
        try {
            File formDir = Ontology.OntologyEnum.Action.storeKeyGetter
                    .getAssistRootDir(domain, Optional.of(ActionFormDescriptorBuilder.KEY_FORM_SUB_DIR));
            // <domainDir>/action-type/form → 上两层即 domain 目录
            testDomainDir = formDir.getParentFile().getParentFile();
            org.apache.commons.io.FileUtils.forceMkdir(formDir);
            try {
                ActionFormDescriptorBuilder.loadDescriptorFromDisk(domain, "no_such_action");
                Assert.fail("产物缺失必须抛错（强一致，不回退现场推导）");
            } catch (IllegalStateException e) {
                Assert.assertTrue("异常消息须含 groovy 路径: " + e.getMessage(),
                        e.getMessage().contains("no_such_action.groovy"));
            }
        } finally {
            org.apache.commons.io.FileUtils.deleteQuietly(testDomainDir);
        }
    }

    private static ActionParameters singleTextParam(String parameterId, String displayName) {
        ActionParameterConfig param = new ActionParameterConfig();
        param.parameterId = parameterId;
        param.displayName = displayName;
        param.order = 0;
        PrimitiveDataType dataType = new PrimitiveDataType();
        dataType.widgetType = new InputTextWidget();
        dataType.required = true;
        param.dataType = dataType;

        ActionParameters params = new ActionParameters();
        params.parameters = new ArrayList<>();
        params.parameters.add(param);
        return params;
    }
}
