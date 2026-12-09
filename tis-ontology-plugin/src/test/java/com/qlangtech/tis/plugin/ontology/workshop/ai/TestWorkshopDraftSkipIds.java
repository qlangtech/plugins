package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.DraftArtifact;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.trigger.util.JsonUtil;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;

/**
 * step-22：勾选否决（skipIds）过滤 → 页面重建 → 落盘 的全链路测试。
 *
 * <p>复用 {@code TestComponentFactoryPersist} 的真实管线 fixture（flat json 样例 +
 * 真实 store 落盘），断言锚点：
 * <ul>
 *   <li>{@code DraftArtifact.filterByAccepted} —— 否决的变量 / widget 不进过滤批；</li>
 *   <li>重建页只含选中 widget（被否决 widget 不留空壳 section）；</li>
 *   <li>过滤批 persist 后 store round-trip：变量 / widget 只有选中项。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class TestWorkshopDraftSkipIds {

    private static final String ONTOLOGY_DOMAIN_ID = "ai_skipids_domain";
    private static final String MODULE_NAME = "ai_skipids_module";

    private PartialSettedPluginContext pluginContext;

    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            return tis != null //
                    && !Objects.requireNonNull(tis.getDescriptorList(IWorkshopWidget.class)).isEmpty();
        } catch (Throwable t) {
            return false;
        }
    }

    @Before
    public void setUp() {
        org.junit.Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过",
                tisDescriptorReachable());
        this.pluginContext = new PartialSettedPluginContext();
        DefaultContext turbieContext = new DefaultContext();
        UploadPluginMeta.putPluginMeta(turbieContext, UploadPluginMeta.parse("widget:require,"
                + NAME_ONTOLOGY_DOMAIN + "_" + ONTOLOGY_DOMAIN_ID
                + "," + KEY_WORKSHOP + "_" + MODULE_NAME));
        pluginContext.setContext(turbieContext);
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        IPluginContext.setPluginContext(null);
        FileUtils.deleteQuietly(WorkshopModule.getWorkshopDir(ONTOLOGY_DOMAIN_ID, MODULE_NAME));
    }

    // ──────────────────── fixture（照 TestComponentFactoryPersist 口径） ────────────────────

    private static ObjectSetVariable buildVariable(String name) {
        JSONObject json = JsonUtil.loadJSON(TestWorkshopDraftSkipIds.class,
                "sample/object-set-variable.flat.json");
        json.getJSONObject("vals").put("name", name);
        return new PluginInstanceBuilder().build(json, ObjectSetVariable.class);
    }

    private static ObjectTableWidget buildWidget(String id, String objectSetVar) {
        JSONObject json = JsonUtil.loadJSON(TestWorkshopDraftSkipIds.class,
                "sample/object-table-widget.flat.json");
        json.getJSONObject("vals").put("id", id);
        json.getJSONObject("vals").put("objectSetVar", objectSetVar);
        return new PluginInstanceBuilder().build(json, ObjectTableWidget.class);
    }

    private static WidgetProfile profileOf(String widgetType) {
        // WidgetProfile record: (widgetType=impl FQCN, displayName, category, description)；
        // category 只影响 section 分组名，测试不敏感
        return new WidgetProfile(widgetType, "表格", "数据展示", "desc");
    }

    private static WorkshopDraftItem item(int id, WorkshopDraftItem.DraftKind kind, String name,
                                          boolean selected) {
        return item(id, kind, name, List.of(), List.of(), selected);
    }

    private static WorkshopDraftItem item(int id, WorkshopDraftItem.DraftKind kind, String name,
                                          List<String> varRefs, List<String> actionRefs, boolean selected) {
        WorkshopDraftItem i = new WorkshopDraftItem(id, kind, name, "", varRefs, actionRefs);
        i.setSelected(selected);
        return i;
    }

    // ──────────────────── 主用例 ────────────────────

    @Test
    public void testRejectWidgetAndVariableThenPersistOnlyAccepted() throws Exception {
        // 草稿：2 变量 + 2 widget；否决 date_range 变量与 date_filter widget
        ObjectSetVariable keepVar = buildVariable("order_objects");
        ObjectSetVariable dropVar = buildVariable("date_range");
        ObjectTableWidget keepWidget = buildWidget("order_table", "order_objects");
        ObjectTableWidget dropWidget = buildWidget("date_filter", "date_range");

        GenerationBatch fullBatch = new GenerationBatch( //
                List.of(keepVar, dropVar), List.of(keepWidget, dropWidget), List.of());

        WidgetProfile profile = profileOf(ObjectTableWidget.class.getName());
        WorkshopPage fullPage = new ComponentFactory().buildDefaultPage( //
                fullBatch.widgets(), List.of(profile));

        DraftArtifact artifact = new DraftArtifact(fullBatch, fullPage, List.of("Order"), //
                Map.of(profile.widgetType(), profile));

        List<WorkshopDraftItem> selections = List.of( //
                item(1, WorkshopDraftItem.DraftKind.variable, "order_objects", true), //
                item(2, WorkshopDraftItem.DraftKind.variable, "date_range", false), //
                // varRefs 由生成侧 DraftRefsExtractor 装配 —— 这里按真实载荷手工给
                item(3, WorkshopDraftItem.DraftKind.widget, "order_table",
                        List.of("order_objects"), List.of(), true), //
                item(4, WorkshopDraftItem.DraftKind.widget, "date_filter",
                        List.of("date_range"), List.of(), false));

        // ══ 依赖校验：否决的 date_range 只被同样否决的 date_filter 引用 → 放行 ══
        Assert.assertTrue(DraftDependencyValidator.validate(selections).isEmpty());

        // ══ filterByAccepted ══
        GenerationBatch filtered = artifact.filterByAccepted(selections);
        Assert.assertEquals(List.of("order_objects"), filtered.variables().stream()
                .map(WorkshopVariable::getName).collect(Collectors.toList()));
        Assert.assertEquals(List.of("order_table"), filtered.widgets().stream()
                .map((w) -> w.id).collect(Collectors.toList()));

        // ══ 重建页：只含选中 widget ══
        Set<String> acceptedTypes = filtered.widgets().stream()
                .map((w) -> w.getClass().getName()).collect(Collectors.toSet());
        WorkshopPage rebuiltPage = new ComponentFactory().buildDefaultPage( //
                filtered.widgets(), artifact.widgetProfiles().values().stream()
                        .filter((p) -> acceptedTypes.contains(p.widgetType()))
                        .collect(Collectors.toList()));
        long rebuiltWidgetCount = rebuiltPage.sections.stream() //
                .flatMap((s) -> s.widgets.stream()) //
                .count();
        Assert.assertEquals("重建页应只含 1 个选中 widget", 1, rebuiltWidgetCount);

        // ══ 落盘 + store round-trip：只有选中项 ══
        // 返回值含页面/section identity（buildDefaultPage 产物的 UUID），前两位 = 变量/widget
        List<String> written = new ComponentFactory().persist(filtered, rebuiltPage,
                ONTOLOGY_DOMAIN_ID, MODULE_NAME, pluginContext, null);
        Assert.assertTrue("落盘清单应含选中变量与 widget（前两位）: " + written,
                written.size() >= 2 //
                        && "order_objects".equals(written.get(0)) //
                        && "order_table".equals(written.get(1)));

        List<WorkshopVariable> variables //
                = new WorkshopVariable.WorkshopVariableStoreGetter()
                .loadAll(ONTOLOGY_DOMAIN_ID, Optional.of(MODULE_NAME));
        Assert.assertEquals("被否决变量不应落盘", 1, variables.size());
        Assert.assertEquals("order_objects", variables.get(0).getName());

        List<WorkshopWidget> widgets = WorkshopWidgetStore
                .create(ONTOLOGY_DOMAIN_ID, MODULE_NAME).listAll();
        Assert.assertEquals("被否决 widget 不应落盘", 1, widgets.size());
        Assert.assertEquals("order_table", widgets.get(0).id);
    }

    /** 否决「被选中 widget 引用的变量」应被依赖校验拦截（墙在最终落盘前） */
    @Test
    public void testRejectReferencedVariableBlockedBeforePersist() {
        ObjectSetVariable keepVar = buildVariable("order_objects");
        ObjectTableWidget keepWidget = buildWidget("order_table", "order_objects");
        GenerationBatch batch = new GenerationBatch( //
                List.of(keepVar), List.of(keepWidget), List.of());
        DraftArtifact artifact = new DraftArtifact(batch, //
                new ComponentFactory().buildDefaultPage(batch.widgets(),
                        List.of(profileOf(ObjectTableWidget.class.getName()))), //
                List.of(), Map.of());

        List<WorkshopDraftItem> illegal = List.of( //
                item(1, WorkshopDraftItem.DraftKind.variable, "order_objects", false), //
                item(2, WorkshopDraftItem.DraftKind.widget, "order_table",
                        List.of("order_objects"), List.of(), true));
        List<String> violations = DraftDependencyValidator.validate(illegal);
        Assert.assertEquals("否决被引用变量必须被拦截", 1, violations.size());
    }
}
