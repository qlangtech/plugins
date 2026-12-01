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
import com.qlangtech.tis.plugin.ontology.graphrag.GraphRAGService;
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ComponentSelection;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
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
import org.mockito.Mockito;

import java.io.File;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;

/**
 * step-18: 两阶段落盘（stores 写入 + 缓存失效）测试。
 *
 * <p>真实磁盘（{@code WorkshopModule.getWorkshopDir}），域/模块名取独特值 +
 * {@code @After} 整目录清理（TestActionRuleSetterPersistence 同款口径）。
 * 实例构造复用 step-13 round-trip 样例（真实走管线），落盘走真实 store 链
 * （变量裸 getter store + {@link WorkshopWidgetStore}），round-trip 断言
 * 「写后从 store 读回，identity 与字段一致」。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestComponentFactoryPersist {

    /** 足够独特，避免碰到真实环境里的同名 domain / module（@After 整目录清理） */
    private static final String ONTOLOGY_DOMAIN_ID = "ai_persist_domain";
    private static final String MODULE_NAME = "ai_persist_module";

    private static final String OBJECT_TABLE_WIDGET //
            = "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget";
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

    // ──────────────────── 实例构造（复用 step-13 样例，真实管线） ────────────────────

    private static ObjectSetVariable buildVariable(String name) {
        JSONObject json = JsonUtil.loadJSON(TestComponentFactoryPersist.class,
                "sample/object-set-variable.flat.json");
        json.getJSONObject("vals").put("name", name);
        return new PluginInstanceBuilder().build(json, ObjectSetVariable.class);
    }

    private static ObjectTableWidget buildWidget(String id, String objectSetVar) {
        JSONObject json = JsonUtil.loadJSON(TestComponentFactoryPersist.class,
                "sample/object-table-widget.flat.json");
        json.getJSONObject("vals").put("id", id);
        json.getJSONObject("vals").put("objectSetVar", objectSetVar);
        return new PluginInstanceBuilder().build(json, ObjectTableWidget.class);
    }

    /** 手工组装批产物（生成主循环已由 TestGenerationLoop 覆盖，这里聚焦落盘） */
    private static GenerationBatch batchOf(WorkshopVariable variable, ObjectTableWidget widget) {
        return new GenerationBatch(List.of(variable), List.of(widget), List.of());
    }

    // ──────────────────── 1. persist + round-trip ────────────────────

    @Test
    public void testPersistAndRoundTrip() throws Exception {
        ObjectSetVariable variable = buildVariable("order_objects");
        ObjectTableWidget widget = buildWidget("order_table", "order_objects");
        // sectionId 是保存期必填的归属字段（WorkshopWidget.beforeSaved），真实链路由
        // step-19 的 pages 组装赋值；本测试手动赋值以聚焦落盘本身
        widget.sectionId = "sec_main";

        List<String> written = new ComponentFactory().persist(
                batchOf(variable, widget), ONTOLOGY_DOMAIN_ID, MODULE_NAME,
                pluginContext, null);

        // 返回值按写入顺序（变量 → widget）
        Assert.assertEquals(List.of("order_objects", "order_table"), written);

        // ══ 变量 round-trip：从 store 读回，identity 与字段一致 ══
        List<WorkshopVariable> variables //
                = new WorkshopVariable.WorkshopVariableStoreGetter()
                .loadAll(ONTOLOGY_DOMAIN_ID, Optional.of(MODULE_NAME));
        Assert.assertEquals(1, variables.size());
        WorkshopVariable reloadedVar = variables.get(0);
        Assert.assertEquals("order_objects", reloadedVar.getName());
        Assert.assertTrue("应还原为 ObjectSetVariable", reloadedVar instanceof ObjectSetVariable);
        Assert.assertTrue("definitionConfig 应一并还原",
                reloadedVar.getDefinitionConfig() //
                        instanceof com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig);

        // ══ widget round-trip：store.listAll() 读回 ══
        List<com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget> widgets //
                = com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore
                .create(ONTOLOGY_DOMAIN_ID, MODULE_NAME).listAll();
        Assert.assertEquals(1, widgets.size());
        com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget reloadedWidget = widgets.get(0);
        Assert.assertEquals("order_table", reloadedWidget.id);
        Assert.assertEquals("订单列表", reloadedWidget.title);
        Assert.assertTrue("应还原为 ObjectTableWidget", reloadedWidget instanceof ObjectTableWidget);
        Assert.assertEquals("绑定字段应 round-trip", "order_objects",
                ((ObjectTableWidget) reloadedWidget).objectSetVar);

        // ══ 目录检查：widgets/ 文件命名 + XML 含 impl FQCN ══
        File widgetFile = new File(WorkshopModule.getWorkshopDir(ONTOLOGY_DOMAIN_ID, MODULE_NAME),
                "widgets/order_table.xml");
        Assert.assertTrue("widget XML 应存在: " + widgetFile, widgetFile.isFile());
        String xml = FileUtils.readFileToString(widgetFile, "UTF-8");
        Assert.assertTrue("XML 应含 impl FQCN: " + widgetFile, xml.contains(OBJECT_TABLE_WIDGET));
    }

    // ──────────────────── 2. 中途失败补偿 ────────────────────

    @Test
    public void testRollbackOnMidwayFailure() {
        ObjectSetVariable okVariable = buildVariable("good_objects");
        // 第 2 阶段（widget）写入失败：缺 sectionId → WorkshopWidget.beforeSaved 抛
        // （sectionId 由 step-19 pages 组装赋值；ComponentFactory 刻意不伪造实体字段，
        //  缺失即保存失败走补偿——正是文档要求的「widget 落盘抛异常 → 已写变量补偿删除」）
        ObjectTableWidget widget = buildWidget("order_table", "good_objects");

        GenerationBatch batch = new GenerationBatch(
                List.of(okVariable), List.of(widget), List.of());

        File variableFile = new File(WorkshopModule.getWorkshopDir(ONTOLOGY_DOMAIN_ID, MODULE_NAME),
                "variables/good_objects.xml");
        try {
            new ComponentFactory().persist(batch, ONTOLOGY_DOMAIN_ID, MODULE_NAME,
                    pluginContext, null);
            Assert.fail("第二笔写入失败应抛 GenerationException");
        } catch (GenerationException e) {
            Assert.assertTrue("异常应说明已回滚: " + e.getMessage(), e.getMessage().contains("回滚"));
        }

        // 已写变量被补偿删除：目录回到生成前状态
        Assert.assertFalse("第一笔已写的变量文件应被补偿删除: " + variableFile,
                variableFile.exists());
        List<WorkshopVariable> variables //
                = new WorkshopVariable.WorkshopVariableStoreGetter()
                .loadAll(ONTOLOGY_DOMAIN_ID, Optional.of(MODULE_NAME));
        Assert.assertTrue("补偿后 store 里不应再有本批实体", variables.isEmpty());
        // widget 未写（顺序约束：变量全部完成后才写 widget）
        Assert.assertFalse("widget 文件不应存在（未走到 widget 轮）",
                new File(WorkshopModule.getWorkshopDir(ONTOLOGY_DOMAIN_ID, MODULE_NAME),
                        "widgets/order_table.xml").exists());
    }

    // ──────────────────── 3. 落盘后缓存失效生效（listAll 可见新实体） ────────────────────

    @Test
    public void testCacheInvalidationAfterPersist() {
        // 先落一个变量（saveVariable 内部 cleanPlugins）+ 末尾统一 invalidateWorkshopData；
        // 再次 persist 同名变量（更新）后 listAll 仍读到新值 —— 验证缓存失效链路真实生效
        ObjectSetVariable v1 = buildVariable("order_objects");
        new ComponentFactory().persist(
                new GenerationBatch(List.of(v1), List.of(), List.of()),
                ONTOLOGY_DOMAIN_ID, MODULE_NAME, pluginContext, null);

        // 更新同一 identity（改 objectType 模拟内容变化）
        ObjectSetVariable v2 = buildVariable("order_objects");
        ((com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig) //
                v2.getDefinitionConfig()).objectType = "Customer";
        new ComponentFactory().persist(
                new GenerationBatch(List.of(v2), List.of(), List.of()),
                ONTOLOGY_DOMAIN_ID, MODULE_NAME, pluginContext, null);

        List<WorkshopVariable> variables //
                = new WorkshopVariable.WorkshopVariableStoreGetter()
                .loadAll(ONTOLOGY_DOMAIN_ID, Optional.of(MODULE_NAME));
        Assert.assertEquals("更新后应仍只有一个文件", 1, variables.size());
        Assert.assertEquals("缓存失效后应读到新值（Customer）", "Customer",
                ((com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig) //
                        variables.get(0).getDefinitionConfig()).objectType);
    }
}
