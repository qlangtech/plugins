/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopSection;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopPageStore;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopSectionStore;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.trigger.util.JsonUtil;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;

/**
 * step-19: module-save 快照组装（pages）测试。
 *
 * <p>核心用例是「非空模块回归」：<b>快照全量语义</b>——持久化走的覆盖写 + 差集删除
 * （pages {@code replaceAll} / sections {@code deleteNotIn}），快照里漏了既有 page
 * 该 page 就被删。因此用例先 seed 既有 page + section，再追加本批 page，
 * 断言两者都在、既有未被差集删除。
 *
 * <p>真实磁盘（{@code WorkshopModule.getWorkshopDir}），域/模块名取独特值 +
 * {@code @After} 整目录清理（TestActionRuleSetterPersistence 同款口径）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestModuleSaveSnapshot {

    /** 足够独特，避免碰到真实环境里的同名 domain / module（@After 整目录清理） */
    private static final String ONTOLOGY_DOMAIN_ID = "ai_snapshot_domain";
    private static final String MODULE_NAME = "ai_snapshot_module";

    private static final String OBJECT_TABLE_WIDGET //
            = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget";
    private static final String FILTER_LIST_WIDGET //
            = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.FilterListWidget";
    private static final String OBJECT_SET_VARIABLE //
            = "com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable";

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
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());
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

    // ──────────────────── 实例构造（复用 step-13 样例） ────────────────────

    private static ObjectSetVariable buildVariable(String name) {
        JSONObject json = JsonUtil.loadJSON(TestModuleSaveSnapshot.class,
                "sample/object-set-variable.flat.json");
        json.getJSONObject("vals").put("name", name);
        return new PluginInstanceBuilder().build(json, ObjectSetVariable.class);
    }

    private static <T extends WorkshopWidget> T buildWidget(String impl, Class<T> expectType,
                                                            String id, String title, String objectSetVar) {
        JSONObject json = JsonUtil.loadJSON(TestModuleSaveSnapshot.class,
                "sample/object-table-widget.flat.json");
        json.put("impl", impl);
        JSONObject vals = json.getJSONObject("vals");
        // 公共字段三个 widget 都有；ObjectTableWidget 专属字段（columns/pagenator）只留给
        // 该 impl——其它 impl 的 descriptor 里没有这些键，转换链会 "pt is null" 抛
        vals.put("id", id);
        vals.put("title", title);
        vals.put("objectSetVar", objectSetVar);
        if (!OBJECT_TABLE_WIDGET.equals(impl)) {
            vals.remove("columns");
            vals.remove("pagenator");
        }
        return new PluginInstanceBuilder().build(json, expectType);
    }

    /** widget profile（category 供 buildDefaultPage 分组排序） */
    private static WidgetProfile profile(String impl, String category) {
        return new WidgetProfile(impl, "X", category, "说明");
    }

    // ──────────────────── 1. buildDefaultPage：确定性拼装 ────────────────────

    @Test
    public void testBuildDefaultPageSectionOrder() {
        ComponentFactory factory = new ComponentFactory();
        // 两个不同 impl → 两个不同 category（filtering / core-display）：
        // 同 impl 两实例只能同组（category 按 impl 推断），跨类别排序须用不同组件
        com.qlangtech.tis.plugin.ontology.workshop.widget.impl.FilterListWidget filterWidget //
                = buildWidget(FILTER_LIST_WIDGET,
                com.qlangtech.tis.plugin.ontology.workshop.widget.impl.FilterListWidget.class,
                "w_filter", "状态筛选", "order_objects");
        ObjectTableWidget displayWidget //
                = buildWidget(OBJECT_TABLE_WIDGET, ObjectTableWidget.class,
                "w_table", "订单列表", "order_objects");

        com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage page = factory.buildDefaultPage(
                List.of(displayWidget, filterWidget), // 故意把 display 放前面，验证排序纠正
                List.of(profile(OBJECT_TABLE_WIDGET, "core-display"),
                        profile(FILTER_LIST_WIDGET, "filtering")));

        Assert.assertEquals("主页面", page.name);
        Assert.assertNotNull("template 必填", page.template);
        // 排序：filtering 在前、core-display 在后（文档的确定性排布规则）
        Assert.assertEquals(2, page.sections.size());
        Assert.assertEquals("筛选", page.sections.get(0).name);
        Assert.assertEquals("数据展示", page.sections.get(1).name);
        // 归属外键：section.parent 指回 page；widget.sectionId 指向所属 section
        for (WorkshopSection section : page.sections) {
            // WorkshopCptParentId 未实现 equals，逐字段比对
            Assert.assertEquals("section 应指回本 page", page.id, section.parent.parentId);
            Assert.assertEquals(com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopCptParentId
                            .pageParent(page.id).parentType,
                    section.parent.parentType);
        }
        Assert.assertEquals(filterWidget.sectionId, page.sections.get(0).id);
        Assert.assertEquals(displayWidget.sectionId, page.sections.get(1).id);
        Assert.assertEquals(Integer.valueOf(0), filterWidget.sortOrder);
        Assert.assertEquals(Integer.valueOf(0), displayWidget.sortOrder);
    }

    // ──────────────────── 2. 空模块：快照含 1 个新 page，round-trip ────────────────────

    @Test
    public void testPersistOnEmptyModule() {
        ComponentFactory factory = new ComponentFactory();
        ObjectSetVariable variable = buildVariable("order_objects");
        ObjectTableWidget widget = buildWidget(OBJECT_TABLE_WIDGET, ObjectTableWidget.class, "order_table", "订单列表", "order_objects");

        com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage page //
                = factory.buildDefaultPage(List.of(widget), List.of(profile(OBJECT_TABLE_WIDGET, "core-display")));
        GenerationBatch batch = new GenerationBatch(List.of(variable), List.of(widget), List.of());

        factory.persist(batch, page, ONTOLOGY_DOMAIN_ID, MODULE_NAME, pluginContext, null);

        // page round-trip：从 store 读回，结构一致
        List<WorkshopPage> pages = WorkshopPageStore.create(ONTOLOGY_DOMAIN_ID, MODULE_NAME).listAll();
        Assert.assertEquals(1, pages.size());
        WorkshopPage reloaded = pages.get(0);
        Assert.assertEquals(page.id, reloaded.id);
        Assert.assertEquals("主页面", reloaded.name);

        // section round-trip：读回的 section 引用的 widget identity 与已落盘 widget 一致
        List<WorkshopSection> sections //
                = WorkshopSectionStore.create(ONTOLOGY_DOMAIN_ID, MODULE_NAME).listAll();
        Assert.assertEquals(1, sections.size());
        Assert.assertEquals(page.sections.get(0).id, sections.get(0).id);
        Assert.assertEquals("数据展示", sections.get(0).name);

        List<WorkshopWidget> widgets //
                = WorkshopWidgetStore.create(ONTOLOGY_DOMAIN_ID, MODULE_NAME).listAll();
        Assert.assertEquals(1, widgets.size());
        Assert.assertEquals("order_table", widgets.get(0).id);
        Assert.assertEquals("widget 的 sectionId 与 section 一致（引用完整性）",
                sections.get(0).id, widgets.get(0).sectionId);
    }

    // ──────────────────── 3. 非空模块回归（关键）：既有 page 不被差集删除 ────────────────────

    @Test
    public void testAppendKeepsExistingPages() throws Exception {
        // seed 既有 page（独立 XML：pages/{id}.xml）+ 既有 section（sections/{id}.xml）
        WorkshopPage existingPage = new com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage();
        existingPage.id = java.util.UUID.randomUUID().toString();
        existingPage.name = "既有页A";
        existingPage.displayName = "既有页A";
        existingPage.template //
                = com.qlangtech.tis.plugin.ontology.workshop.model.page.PageTemplate.createDefault();
        WorkshopSection existingSection = new com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopSection();
        existingSection.id = java.util.UUID.randomUUID().toString();
        existingSection.name = "既有区块";
        existingSection.layout //
                = new com.qlangtech.tis.plugin.ontology.workshop.model.section.RowsLayout();
        existingSection.dropHandling //
                = new com.qlangtech.tis.plugin.ontology.workshop.model.section.DropHandlingDefault();
        existingPage.addSection(existingSection);

        WorkshopPageStore pageStore = WorkshopPageStore.create(ONTOLOGY_DOMAIN_ID, MODULE_NAME);
        pageStore.save(pluginContext, Optional.empty(), existingPage);
        Assert.assertTrue("前置条件：既有 page 已落盘", pageStore.getPageFile(existingPage.id).isFile());

        WorkshopSectionStore sectionStore = WorkshopSectionStore.create(ONTOLOGY_DOMAIN_ID, MODULE_NAME);
        sectionStore.save(pluginContext, Optional.empty(), existingSection);

        // ══ 追加本批 page（含 1 个新 widget）══
        ComponentFactory factory = new ComponentFactory();
        ObjectSetVariable variable = buildVariable("order_objects");
        ObjectTableWidget widget = buildWidget(OBJECT_TABLE_WIDGET, ObjectTableWidget.class, "order_table", "订单列表", "order_objects");
        com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage newPage //
                = factory.buildDefaultPage(List.of(widget), List.of(profile(OBJECT_TABLE_WIDGET, "core-display")));

        factory.persist(new GenerationBatch(List.of(variable), List.of(widget), List.of()),
                newPage, ONTOLOGY_DOMAIN_ID, MODULE_NAME, pluginContext, null);

        // 既有 page 仍在（快照全量语义：没有因「快照里只有新 page」而被差集删除）
        Assert.assertTrue("既有 page A 必须仍在: " + pageStore.getPageFile(existingPage.id),
                pageStore.getPageFile(existingPage.id).isFile());
        List<WorkshopPage> pages = pageStore.listAll();
        Assert.assertEquals("既有 + 新增 = 2 页", 2, pages.size());

        // 既有 section 仍在（差集 keep 集合含既有）
        List<WorkshopSection> sections = sectionStore.listAll();
        Assert.assertEquals("既有 + 新增 = 2 sections", 2, sections.size());
        Assert.assertTrue("既有 section 必须仍在",
                sections.stream().anyMatch((s) -> s.id.equals(existingSection.id)));

        // 新增 side：page.sections 引用的 widget identity 与已落盘 widget 一致
        List<WorkshopWidget> widgets //
                = WorkshopWidgetStore.create(ONTOLOGY_DOMAIN_ID, MODULE_NAME).listAll();
        Assert.assertEquals(1, widgets.size());
        Assert.assertEquals(newPage.sections.get(0).id, widgets.get(0).sectionId);
    }
}
