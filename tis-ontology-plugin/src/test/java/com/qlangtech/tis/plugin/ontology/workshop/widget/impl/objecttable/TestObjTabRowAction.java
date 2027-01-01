package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.objecttable;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor.ParseDescribable;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * 行级 CUD 动作 type-13 元素族（多态基类 {@link ObjTabRowAction} + 两个实现）的契约：
 *
 * <ul>
 *   <li><b>元素标记接口</b> —— 两个实现都必须实现 {@code IPluginStore.MultiDescribleElement}
 *       （缺了列表渲染降级 + {@code everyMultiDescriblePluginFieldElementImplementsContract} 红）；</li>
 *   <li><b>按角色拆实现类的动因</b> —— 框架没有按字段值隐藏字段的条件可见性机制，
 *       create 行用不到的字段只能不在这条继承链上：create 实现类的表单必须只有
 *       「role + actionId」；update / delete 实现类不再有 requiresSelection（button-group
 *       语义照搬的残留，行下拉只在选中行渲染，三角色均无消费点）；</li>
 *   <li><b>identity 语义</b> —— role 枚举兼作行 identity（identity 字段由各实现类自行声明，
 *       常量集收窄到本实现承载的角色）：{@code identityValue()} 必须回角色常量名，
 *       行主键查重据此保证每个角色至多一行；role 未填（中间态）回 null 而不是抛/NPE；</li>
 *   <li><b>SELECTABLE 候选注册</b> —— 漏注册的表现是 {@code DescriptorsJSON#getSelectOptions}
 *       抛「has not been register」、整张配置表单打不开，两个实现描述符逐一探针
 *       （选项 getter 求值撞 IPluginContext 线程本地为空时放行，口径同
 *       {@code TestFilterItemConfigContract}）；</li>
 *   <li><b>可枚举候选池</b> —— {@code enumableSet=true} 三固定角色勾选建行：
 *       Option.value 必须与 identityValue() 逐字一致（generate_target_instance 勾选过滤的
 *       唯一凭据，错位的表现是「勾了却加不进、静默无反应」）；且候选逻辑放在
 *       {@code BasicDescriptor} 共享层 —— 勾选器 POST 的 impl 落在哪个实现上不可预期，
 *       经继承必须命中同一份实现；已配置的同角色行必须原样复用（generate_target_instance
 *       以候选实例整体重建列表字段，不复用 = 重开勾选器确认一次就清空已绑字段）。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2027/1/1
 */
public class TestObjTabRowAction {

    @Test
    public void elementImplementsMultiDescribleElementContract() {
        for (Class<?> clazz : List.of(ObjTabRowAction.class, ObjTabCreateAction.class, ObjTabUpdateDeleteAction.class)) {
            Assert.assertTrue(clazz.getSimpleName() + " 必须实现 MultiDescribleElement",
                    IPluginStore.MultiDescribleElement.class.isAssignableFrom(clazz));
        }
    }

    @Test
    public void createRowFormIsMinimal() {
        Set<String> createFields = fieldNames(ObjTabCreateAction.class.getDeclaredFields());
        Assert.assertEquals("create 行表单必须只有「行角色 + 本体动作」两个字段"
                        + "（selectedObjectsVar / confirmBeforeExecute 对 create 无意义）",
                Set.of("role", "actionId"), createFields);

        Set<String> udFields = fieldNames(ObjTabUpdateDeleteAction.class.getDeclaredFields());
        Assert.assertEquals("update / delete 实现类的字段集合",
                Set.of("role", "actionId", "selectedObjectsVar", "confirmBeforeExecute"), udFields);
        Assert.assertFalse("requiresSelection 是 button-group 的语义（按钮常驻才需按选中态启停），"
                        + "行下拉只在选中行渲染，本实现类不应再有该字段",
                udFields.contains("requiresSelection"));
    }

    @Test
    public void identityValueIsRoleConstantName() {
        // create 的 role 字段带初始化器（单常量枚举）：任何途径构造出的 create 行 identity 恒非空
        Assert.assertEquals("create", new ObjTabCreateAction().identityValue());
        Assert.assertEquals("create", new ObjTabCreateAction(ObjTabCreateAction.Role.create).identityValue());

        // update / delete 双常量枚举无初始化器：未选角色的中间态 identity 回 null（不能抛）
        ObjTabUpdateDeleteAction udRow = new ObjTabUpdateDeleteAction();
        Assert.assertNull("新建行 role 未填：identity 回 null（不能抛）", udRow.identityValue());
        Assert.assertEquals("update", new ObjTabUpdateDeleteAction(ObjTabUpdateDeleteAction.Role.update).identityValue());
        Assert.assertEquals("delete", new ObjTabUpdateDeleteAction(ObjTabUpdateDeleteAction.Role.delete).identityValue());
    }

    @Test
    public void selectableCandidatesAreRegistered() {
        // 两条 SELECTABLE 注册都放在 BasicDescriptor 构造器里，两个实现描述符构造时均会执行
        for (ObjTabRowAction.BasicDescriptor descriptor
                : List.of(new ObjTabCreateAction.DftDescriptor(), new ObjTabUpdateDeleteAction.DftDescriptor())) {
            for (String field : List.of("actionId", "selectedObjectsVar")) {
                try {
                    Assert.assertNotNull(descriptor.getSelectOptions(field));
                } catch (IllegalStateException e) {
                    Assert.assertFalse(field + " 未在 BasicDescriptor 构造器中 registerSelectOptions"
                            + " —— 表单会报错：" + e.getMessage(), //
                            String.valueOf(e.getMessage()).contains("has not been register"));
                } catch (Throwable t) {
                    // 已注册，只是选项 getter 求值需要 TIS 运行期上下文（IPluginContext 线程本地为空）
                }
            }
        }
    }

    @Test
    public void enumerableCandidateSetIdenticalFromBothImplDescriptors() throws Exception {
        // 勾选器 POST 的 impl 参数落在哪个实现描述符上不可预期（取表中第一行 / 描述符表第一个），
        // 候选逻辑放在 BasicDescriptor 共享层：从任一实现描述符发起，候选必须完全一致
        for (ObjTabRowAction.BasicDescriptor descriptor
                : List.of(new ObjTabCreateAction.DftDescriptor(), new ObjTabUpdateDeleteAction.DftDescriptor())) {
            List<Pair<Option, IPluginStore.MultiDescribleElement>> candidates =
                    candidatesOf(descriptor, new ObjectTableWidget());
            Assert.assertEquals("候选必须是三个固定角色", 3, candidates.size());
            for (Pair<Option, IPluginStore.MultiDescribleElement> pair : candidates) {
                Assert.assertEquals("Option.value 必须与 identityValue() 逐字一致（勾选过滤唯一凭据）",
                        pair.getValue().identityValue(), pair.getKey().getValue());
                Assert.assertEquals("宿主未配置该角色时应显示为未勾选", Boolean.FALSE, pair.getKey().isChecked());
            }
            // 勾选项元素按角色分派到正确的实现类（角色即实现）
            Assert.assertTrue("create 候选必须是 ObjTabCreateAction 实例",
                    candidates.get(0).getValue() instanceof ObjTabCreateAction);
            Assert.assertTrue("update / delete 候选必须是 ObjTabUpdateDeleteAction 实例",
                    candidates.get(1).getValue() instanceof ObjTabUpdateDeleteAction
                            && candidates.get(2).getValue() instanceof ObjTabUpdateDeleteAction);
        }
    }

    @Test
    public void configuredRowIsReusedInsteadOfReset() throws Exception {
        ObjectTableWidget widget = new ObjectTableWidget();
        ObjTabCreateAction configuredCreate = new ObjTabCreateAction(ObjTabCreateAction.Role.create);
        configuredCreate.actionId = "my_create_action";
        ObjTabUpdateDeleteAction configuredDelete = new ObjTabUpdateDeleteAction(ObjTabUpdateDeleteAction.Role.delete);
        configuredDelete.actionId = "my_delete_action";
        configuredDelete.selectedObjectsVar = "v_selected";
        widget.itemManipulates = new ArrayList<>(Arrays.asList(configuredCreate, configuredDelete));

        // 从「实现描述符」发起（模拟勾选器 impl 参数落在 update/delete 描述符上的情形）
        List<Pair<Option, IPluginStore.MultiDescribleElement>> candidates =
                candidatesOf(new ObjTabUpdateDeleteAction.DftDescriptor(), widget);
        for (Pair<Option, IPluginStore.MultiDescribleElement> pair : candidates) {
            Object val = pair.getKey().getValue();
            if ("create".equals(val)) {
                Assert.assertSame("已配置的同角色行必须原样复用（generate_target_instance 整体重建列表，"
                        + "不复用 = 重开勾选器确认一次即清空已绑字段）", configuredCreate, pair.getValue());
                Assert.assertEquals("已配置角色在勾选器中应显示为已勾选", Boolean.TRUE, pair.getKey().isChecked());
            } else if ("delete".equals(val)) {
                Assert.assertSame("已配置的同角色行必须原样复用", configuredDelete, pair.getValue());
                Assert.assertEquals("已配置角色在勾选器中应显示为已勾选", Boolean.TRUE, pair.getKey().isChecked());
            } else {
                Assert.assertEquals("未配置角色不应被标记勾选", Boolean.FALSE, pair.getKey().isChecked());
            }
        }
    }

    @Test
    public void heterogeneousCandidatesSerializeWithOwnDescriptor() {
        // 回归：ValueChangePipe.renderValueSerialize2Json 曾把首元素（create 行）的 descriptor
        // 提到循环外套给全列表 —— 勾选器一次勾中 create + update + delete 三个角色时，序列化
        // update/delete 行拿的是 ObjTabCreateAction 的 RootFormProperties，反射读 role 字段
        // 直接抛 IllegalArgumentException（Can not set ObjTabCreateAction$Role field
        // ObjTabCreateAction.role to ObjTabUpdateDeleteAction）。
        // 修法：逐元素用各自实现类的 descriptor（单参 DescribableJSON 构造）。
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        // actionId 字段的 SELECTABLE creator 链要 IPluginContext 线程本地
        // （Ontology.createOntologyEntryCreator → OntologyPluginMeta.createPluginMeta），
        // descriptor parse（getItemJson → getPluginFormPropertyTypes）求值期必须已铺设，
        // TestActionGeneration.setUp 同款
        PartialSettedPluginContext pluginContext = new PartialSettedPluginContext();
        DefaultContext context = new DefaultContext();
        OntologyPluginMeta meta = OntologyPluginMeta.create(Ontology.OntologyEnum.Action, "test_domain")
                .setPersistence();
        // selectedObjectsVar 的变量 creator 要求 meta 携带 workshop 模块名（缺了抛 workshop can not be empty）
        meta.getDelegate().putExtraParams(OntologyDomain.KEY_WORKSHOP, "test_module");
        UploadPluginMeta.putPluginMeta(context, meta.getDelegate());
        pluginContext.setContext(context);
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
        try {
            ObjTabUpdateDeleteAction updateRow = new ObjTabUpdateDeleteAction(ObjTabUpdateDeleteAction.Role.update);
            // update/delete 行独有字段赋值：create 描述符的属性集里没有这个字段，
            // 该值能透传即证明序列化用的是 update/delete 自己的 descriptor（旧实现在这里崩）
            updateRow.selectedObjectsVar = "v_selected";
            List<IPluginStore.MultiDescribleElement> selected = List.of(
                    new ObjTabCreateAction(ObjTabCreateAction.Role.create),
                    updateRow,
                    new ObjTabUpdateDeleteAction(ObjTabUpdateDeleteAction.Role.delete));

            com.alibaba.fastjson.JSONArray json = com.qlangtech.tis.extension.ValueChangePipe
                    .renderValueSerialize2Json(selected);

            Assert.assertEquals("三个角色行各序列化一条", 3, json.size());
            Assert.assertEquals("create 行 impl 必须是 ObjTabCreateAction（异构列表不得共用首元素 impl）",
                    ObjTabCreateAction.class.getName(), json.getJSONObject(0).getString("impl"));
            Assert.assertEquals(ObjTabUpdateDeleteAction.class.getName(), json.getJSONObject(1).getString("impl"));
            Assert.assertEquals(ObjTabUpdateDeleteAction.class.getName(), json.getJSONObject(2).getString("impl"));
            // 各行 identity（role 枚举名）须如实带出
            Assert.assertEquals("create", json.getJSONObject(0).getJSONObject("vals").get("role").toString());
            Assert.assertEquals("update", json.getJSONObject(1).getJSONObject("vals").get("role").toString());
            Assert.assertEquals("delete", json.getJSONObject(2).getJSONObject("vals").get("role").toString());
            Assert.assertEquals("update 行独有的 selectedObjectsVar 须透传",
                    "v_selected", json.getJSONObject(1).getJSONObject("vals").getString("selectedObjectsVar"));
        } finally {
            IPluginContext.setPluginContext(null);
        }
    }

    /**
     * {@code TIS.get()} 惰性初始化 + descriptor 扫描在本机可用；个别环境（如缺 --add-opens）
     * 扫描会失败，此时整个用例跳过（TestActionGeneration#tisDescriptorReachable 同款口径）。
     */
    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            return tis != null && !tis.getDescriptorList(ObjTabRowAction.class).isEmpty();
        } catch (Throwable t) {
            return false;
        }
    }

    private static Set<String> fieldNames(java.lang.reflect.Field[] fields) {
        return Arrays.stream(fields).map(java.lang.reflect.Field::getName)
                .collect(java.util.stream.Collectors.toSet());
    }

    /**
     * {@code getEnumableCandidateSet} 是 protected 且声明链在 tis-plugin 的
     * {@code com.qlangtech.tis.plugin} 包，测试包够不着；而 {@code Descriptor} 无参构造器按
     * {@code getClass().getEnclosingClass()} 推断元素类型（{@code Descriptor.java} 的类型探测），
     * {@code ObjTabRowAction} 之外的描述符子类（匿名 / 命名皆然）构造即 AssertionError ——
     * 子类桥接此路不通，只能反射调 {@code BasicDescriptor} 自己声明的方法、以实现描述符为接收者。
     */
    @SuppressWarnings("unchecked")
    private static List<Pair<Option, IPluginStore.MultiDescribleElement>> candidatesOf(
            ObjTabRowAction.BasicDescriptor descriptor, ObjectTableWidget host) throws Exception {
        Method m = ObjTabRowAction.BasicDescriptor.class
                .getDeclaredMethod("getEnumableCandidateSet", ParseDescribable.class);
        m.setAccessible(true);
        try {
            return (List<Pair<Option, IPluginStore.MultiDescribleElement>>) m.invoke(
                    descriptor, new ParseDescribable<>(host));
        } catch (java.lang.reflect.InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }
}
