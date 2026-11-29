package com.qlangtech.tis.plugin.ontology.impl.action;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.IPropertyType;
import com.qlangtech.tis.extension.impl.PropertyType;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.EnumWidget;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 动态表单 Descriptor 反查（{@link DynamicActionFormDescriptorResolver}）回归测试。
 *
 * <p>钉住的核心契约：{@code ActionFormDescriptorBuilder.writeToDisk} 落盘的
 * {@code form/<actionName>.groovy|.json}，必须能按生成类 FQCN
 * （{@code …impl.<domain>.action.<ClassName>}）经
 * {@code TIS.get().getDescriptor(impl)} 反查还原 —— model_assist 枚举端点
 * （{@code get_enum_model_assist_opts}）走的就是这条路径，此前对动态 impl 恒抛
 * {@code relevant desc can not be null}。
 *
 * <p>同时钉住端点取候选的关键前提：json 注入的字面量 {@code enum} 候选表必须原样保留在
 * {@code PropertyType.getExtraProps()} 中（{@code buildPropertyTypes} 对 model_assist
 * 模式跳过 resolveEnumProp），端点的字面量分支才有的可取。
 *
 * <p>落盘位置由 {@code data.dir} 系统属性决定，没法让 store 改道临时目录，
 * 结束时删掉测试 domain 目录，避免污染本机 TIS 配置。
 */
public class TestDynamicActionFormDescriptorResolver {

    private static final String DOMAIN = "test_resolver_domain";
    private static final String ACTION_NAME = "test_form_action";

    private File testDomainDir;

    @Before
    public void setUp() throws Exception {
        // 测试专用的 data.dir，TIS.pluginCfgRoot 是 getMetaCfgDir() 的派生物（static final），
        // 必须在类加载前生效 —— 这里依赖 mvn surefire 的 systemPropertyVariables 配置；
        // 未配置（本地 IDE 直跑）则退回默认 /opt/data/tis，落盘目录由 @After 清理兜底
        File formDir = formDir();
        testDomainDir = formDir.getParentFile().getParentFile().getParentFile();
        FileUtils.forceMkdir(formDir);
    }

    @After
    public void cleanUp() {
        FileUtils.deleteQuietly(testDomainDir);
    }

    private static File formDir() {
        return Ontology.OntologyEnum.Action.storeKeyGetter
                .getAssistRootDir(DOMAIN, java.util.Optional.of(ActionFormDescriptorBuilder.KEY_FORM_SUB_DIR));
    }

    /**
     * 全链路：参数池 → writeToDisk 落盘 → resolver 还原 → descriptor 可用
     * （getId 等于 impl、字段齐全、字面量 enum 候选保留）。
     */
    @Test
    public void testResolveFromDisk() throws Exception {
        OntologyPluginMeta meta = OntologyPluginMeta.create(Ontology.OntologyEnum.Action, DOMAIN)
                .setPluginIdVal(ACTION_NAME);

        ActionParameterConfig param = new ActionParameterConfig();
        param.parameterId = "department";
        param.displayName = "部门";
        param.order = 0;
        PrimitiveDataType dataType = new PrimitiveDataType();
        // EnumWidget + MODEL_ASSIST 显示模式：正是线上 model_assist 端点报 NPE 的字段形态
        EnumWidget widget = new EnumWidget();
        widget.showStyle = com.qlangtech.tis.extension.impl.EnumFieldMode.MODEL_ASSIST;
        widget.options = new ArrayList<>();
        widget.options.add(option("dpt1", "部门1"));
        widget.options.add(option("dpt2", "部门2"));
        dataType.widgetType = widget;
        dataType.required = true;
        param.dataType = dataType;

        ActionParameters params = new ActionParameters();
        params.parameters = new ArrayList<>();
        params.parameters.add(param);

        // 先落盘（groovy + json 两文件），resolver 只认磁盘
        ActionFormDescriptorBuilder.writeToDisk(meta, params);
        File groovyFile = new File(formDir(), ACTION_NAME + ".groovy");
        assertTrue("groovy 源码应已落盘：" + groovyFile.getAbsolutePath(), groovyFile.exists());

        String impl = ActionFormDescriptorBuilder.resolveFormClassName(DOMAIN, ACTION_NAME);

        // 全链路入口：经 TIS.getDescriptor(impl) 反查（扩展索引查不到 → resolver 兜底）
        Descriptor<?> desc = TIS.get().getDescriptor(impl);
        assertNotNull("落盘表单必须能按 impl 反查还原（resolver 兜底）", desc);
        assertEquals(impl, desc.getId());

        Map<String, IPropertyType> propertyTypes = desc.getPropertyTypes(false);
        assertTrue("propertyTypes can not be empty", MapUtils.isNotEmpty(propertyTypes));
        assertTrue("参数字段必须出现在还原后的 descriptor 中", propertyTypes.containsKey("department"));

        // 端点字面量分支的前提：enum 候选表在 extraProps 中原样保留
        PropertyType deptProp = (PropertyType) propertyTypes.get("department");
        assertNotNull("model_assist 字段的 extraProps 必须非 null（enumMode 也在这里）", deptProp.getExtraProps());
        assertEquals("enumMode 必须还原为 model_assist",
                com.qlangtech.tis.extension.impl.EnumFieldMode.MODEL_ASSIST, deptProp.getEnumFieldMode());
        Object literalEnum = deptProp.getExtraProps().get(Descriptor.KEY_ENUM_PROP);
        assertTrue("字面量 enum 候选必须是 JSONArray", literalEnum instanceof JSONArray);
        JSONArray enumArr = (JSONArray) literalEnum;
        assertEquals("两条候选必须原样保留", 2, enumArr.size());
        JSONObject first = enumArr.getJSONObject(0);
        assertEquals("dpt1", first.get("val"));
        assertEquals("部门1", first.get("label"));
    }

    /**
     * 不归本 resolver 管的 impl 必须返回 null（TIS 继续原有 requireNonNull 报错路径），
     * 且不抛异常、不误扫目录。
     */
    @Test
    public void testForeignImplReturnsNull() {
        DynamicActionFormDescriptorResolver resolver = new DynamicActionFormDescriptorResolver();
        assertNull("非 ontology 前缀必须立即拒绝", resolver.resolve("com.qlangtech.tis.plugin.impl.SomePlugin"));
        assertNull("缺 .action. 中段必须拒绝", resolver.resolve(
                "com.qlangtech.tis.plugin.ontology.impl.test_domain.notaction.Foo"));
        assertNull("domain 段带点必须拒绝", resolver.resolve(
                "com.qlangtech.tis.plugin.ontology.impl.a.b.action.Foo"));
        // 前缀匹配但目录/文件不存在：静默返回 null，让 TIS 报原有错误
        assertNull(resolver.resolve(
                "com.qlangtech.tis.plugin.ontology.impl.no_such_domain.action.NoSuchActionForm"));
    }

    /**
     * 源码文本匹配的边界：package 行逐字相等、类名按词边界（防 FooActionForm 命中 FooActionFormBar）。
     */
    @Test
    public void testMatchSource() {
        String source = """
                package com.qlangtech.tis.plugin.ontology.impl.test_resolver_domain.action

                class TestFormActionActionForm implements Describable<TestFormActionActionForm> {
                }
                """;
        String pkg = ActionFormDescriptorBuilder.resolvePackageName(DOMAIN);
        assertTrue(DynamicActionFormDescriptorResolver.matchSource(source, pkg, "TestFormActionActionForm"));
        // 类名是另一个类名的前缀：词边界必须挡住误命中
        assertFalse("前缀类名不得误命中",
                DynamicActionFormDescriptorResolver.matchSource(source, pkg, "TestFormActionActionFormBar"));
        assertFalse("包名不匹配必须拒绝",
                DynamicActionFormDescriptorResolver.matchSource(source, "com.qlangtech.tis.plugin.ontology.impl.other.action", "TestFormActionActionForm"));
    }

    private static com.qlangtech.tis.plugin.ontology.impl.action.widget.WidgetOptionConfig option(String val, String label) {
        com.qlangtech.tis.plugin.ontology.impl.action.widget.WidgetOptionConfig cfg =
                new com.qlangtech.tis.plugin.ontology.impl.action.widget.WidgetOptionConfig();
        cfg.val = val;
        cfg.label = label;
        return cfg;
    }
}
