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

import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GeneratedAction;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.io.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static com.qlangtech.tis.plugin.ontology.Ontology.ONTOLOGY;

/**
 * step-18: 两阶段落盘的第一阶段（Phase B）——把内存校验通过的
 * {@link GenerationBatch} 写入 variable / Action / widget 三类 store。
 * pages 快照在 step-19。
 *
 * <h3>写入顺序（引用完整性）</h3>
 * <b>变量 → Action → widget</b>：widget 的 objectSetVar 引用变量 identity、
 * 按钮的 actionId 引用 Action 名，被引用方必须先落。
 *
 * <h3>事务语义</h3>
 * 文件落盘无事务回滚——GenerationBatch 在生成阶段已通过全部校验（step-16），
 * 这里只做「先全部构建校验过的、再统一写」；任何写失败走<b>补偿</b>：
 * 逆序删除本次已写实体（幂等，重跑生成流程可整体重来）。
 *
 * <h3>缓存失效</h3>
 * {@link WorkshopWidgetStore}save / delete 路径内部已逐次调
 * {@link WorkshopModule#invalidateWorkshopData}；变量走
 * {@code WorkshopVariable.WorkshopVariableStoreGetter} 裸 store（
 * {@code ...store.WorkshopVariableStore} 整文件已注释、不是活链路），
 * 本类在每笔变量写后 {@code cleanPlugins()} 并在末尾统一 invalidate 兜底。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class ComponentFactory {

    private static final Logger logger = LoggerFactory.getLogger(ComponentFactory.class);

    /**
     * 已写实体记录（补偿用）：kind ∈ variable/action/widget，identity 为各自的落盘主键。
     */
    private record WrittenItem(String kind, String identity) {
    }

    /**
     * 两阶段提交的 Phase B（前提：GenerationBatch 已通过全部校验）。
     *
     * @param batch            生成批产物（含变量 / Action / widget）
     * @param ontologyDomainId 本体域 id（变量与 Action 落在域目录下）
     * @param moduleName       workshop module 名（三类实体目录均按 module 隔离）
     * @param cb               进度回调，可为 null
     * @return 本次成功落盘的实体 identity 清单（按写入顺序）
     * @throws GenerationException 任一笔写失败（已写部分已回滚）
     */
    public List<String> persist(GenerationBatch batch,
                                String ontologyDomainId, String moduleName,
                                IPluginContext pluginContext, ProgressCallback cb) {
        return this.persist(batch, null, ontologyDomainId, moduleName, pluginContext, cb);
    }

    /**
     * v1 后端确定性拼装默认页（不用 LLM 排版——简单、可控、零失败面；LLM 排版留后续增强）：
     * 单页「主页面」，sections 按 widget category 排布
     * （filtering 在前、visualization 次之、core-display 在后，其余类别殿后）。
     *
     * <p><b>副作用（有意）</b>：会把每个 widget 的 {@code sectionId}（保存期必填归属字段，
     * 缺失即 step-18 落盘失败）与 {@code sortOrder} 就地赋值——归速 step-18 的 widget
     * 落盘必须在页面拼装之后执行。
     *
     * @param widgets  本批 widget（会被就地赋 sectionId / sortOrder）
     * @param profiles widget profile（category 来源，按 widgetType FQCN 匹配）
     * @return 组装好的页（id 为新生成 UUID；routeId 留空——可选字段，前端回落 UUID 段）
     */
    public com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage buildDefaultPage(
            List<com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget> widgets,
            List<com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile> profiles) {
        Objects.requireNonNull(widgets, "widgets can not be null");
        Objects.requireNonNull(profiles, "profiles can not be null");

        Map<String, String> categoryByImpl = profiles.stream().collect(
                java.util.stream.Collectors.toMap(
                        com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile::widgetType,
                        com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile::category,
                        (a, b) -> a));

        // 按类别分组（保持出现序），再按「筛选 → 图表 → 数据展示 → 其余」排序
        Map<String, List<com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget>> byCategory //
                = new LinkedHashMap<>();
        for (com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget widget : widgets) {
            String category = categoryByImpl.getOrDefault(widget.getClass().getName(), "custom");
            byCategory.computeIfAbsent(category, (k) -> new ArrayList<>()).add(widget);
        }
        List<String> orderedCategories = new ArrayList<>(byCategory.keySet());
        orderedCategories.sort(java.util.Comparator.comparingInt((c) -> {
            // 越小越靠前；未收录类别统一排 100，按出现序稳定
            return switch (c) {
                case "filtering" -> 0;
                case "visualization" -> 1;
                case "core-display" -> 2;
                default -> 100;
            };
        }));

        com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage page //
                = new com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage();
        page.id = java.util.UUID.randomUUID().toString();
        page.name = "主页面";
        page.displayName = "主页面";
        page.template = com.qlangtech.tis.plugin.ontology.workshop.model.page.PageTemplate.createDefault();

        int sectionOrder = 0;
        for (String category : orderedCategories) {
            List<com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget> group //
                    = byCategory.get(category);
            if (group.isEmpty()) {
                continue;
            }
            com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopSection section //
                    = new com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopSection();
            section.id = java.util.UUID.randomUUID().toString();
            section.name = categoryTitle(category);
            section.layout = new com.qlangtech.tis.plugin.ontology.workshop.model.section.RowsLayout();
            section.dropHandling //
                    = new com.qlangtech.tis.plugin.ontology.workshop.model.section.DropHandlingDefault();
            section.sortOrder = sectionOrder++;

            int widgetOrder = 0;
            for (com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget widget : group) {
                widget.sectionId = section.id;
                widget.sortOrder = widgetOrder++;
                section.addWidget(widget);
            }
            page.addSection(section);
        }
        page.normalizeSectionOrder();
        return page;
    }

    private static String categoryTitle(String category) {
        return switch (category) {
            case "filtering" -> "筛选";
            case "visualization" -> "图表";
            case "core-display" -> "数据展示";
            case "event-navigation" -> "事件导航";
            default -> "其它";
        };
    }

    /**
     * 含 pages 的完整落盘（step-18 + step-19）：变量 → Action → widget → page/sections。
     *
     * <h3>pages 的「快照全量」语义（memory 钉过）</h3>
     * module-save 家族是<b>覆盖写 + 差集删除</b>——快照里缺了已有 page，该 page 就被删。
     * 因此本方法先读既有 pages、并上本批 page 再整体写（{@code replaceAll}）；
     * sections 用「既有 ∪ 新增」的 keep 集合做差集删除——既有 sections 一律保留。
     * overlays / headerWidgets 不归本方法管（不触碰即不删）。
     *
     * <p>section 落盘必须走 <b>self-management 路径</b>
     * （{@code createSelfManagementMeta} + {@code manipuldateProcess}）：
     * {@code WorkshopSectionStore} 裸 save 的 meta 缺 workshop extraParam，
     * 会在 section 的 {@code manipuldateProcess} 取模块名处抛错（doSaveModule 同款口径）。
     *
     * @param page 由 {@link #buildDefaultPage} 组装的页（可 null = 只落三类实体，跳过 pages）
     */
    public List<String> persist(GenerationBatch batch,
                                com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage page,
                                String ontologyDomainId, String moduleName,
                                IPluginContext pluginContext, ProgressCallback cb) {
        Objects.requireNonNull(batch, "batch can not be null");
        List<String> written = new ArrayList<>();
        List<WrittenItem> writtenItems = new ArrayList<>();
        try {
            // ══ 1. 变量（被引用方先落）══
            for (WorkshopVariable variable : batch.variables()) {
                saveVariable(ontologyDomainId, moduleName, pluginContext, variable);
                writtenItems.add(new WrittenItem("variable", variable.getName()));
                written.add(variable.getName());
                if (cb != null) {
                    cb.onProgress(written.size() * 100 / total(batch),
                            "已落盘变量 " + variable.getName());
                }
            }

            // ══ 2. Action（三文件链，含补偿）══
            for (GeneratedAction action : batch.actions()) {
                ActionPersistence.persist(ontologyDomainId, action, pluginContext);
                writtenItems.add(new WrittenItem("action", action.actionName()));
                written.add(action.actionName());
                if (cb != null) {
                    cb.onProgress(written.size() * 100 / total(batch),
                            "已落盘 Action " + action.actionName());
                }
            }

            // ══ 3. widget（最后：引用变量与 Action 名；sectionId 已由 buildDefaultPage 赋值）══
            WorkshopWidgetStore widgetStore = WorkshopWidgetStore.create(ontologyDomainId, moduleName);
            for (com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget widget : batch.widgets()) {
                widgetStore.save(pluginContext, Optional.empty(), widget);
                writtenItems.add(new WrittenItem("widget", widget.id));
                written.add(widget.id);
                if (cb != null) {
                    cb.onProgress(written.size() * 100 / total(batch),
                            "已落盘 widget " + widget.title);
                }
            }

            // ══ 4. page / sections（step-19；page == null 跳过）══
            if (page != null) {
                persistPage(page, ontologyDomainId, moduleName, pluginContext);
                writtenItems.add(new WrittenItem("page", page.id));
                written.add(page.id);
                for (com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopSection section //
                        : Objects.requireNonNull(page.sections, "page.sections can not be null")) {
                    writtenItems.add(new WrittenItem("section", section.id));
                    written.add(section.id);
                }
                if (cb != null) {
                    cb.onProgress(100, "已落盘页面 " + page.displayName
                            + "（sections " + page.sections.size() + " 个）");
                }
            }

            // ══ 5. 缓存失效兜底（widget store 逐次已 invalidate；变量裸 store 未见效，统一兜）══
            WorkshopModule.invalidateWorkshopData(ontologyDomainId, moduleName);

            logger.info("persist batch done: variables={}, actions={}, widgets={}, page={} under domain={} module={}",
                    batch.variables().size(), batch.actions().size(), batch.widgets().size(),
                    page == null ? "n/a" : page.id, ontologyDomainId, moduleName);
            return written;
        } catch (Exception e) {
            rollback(writtenItems, ontologyDomainId, moduleName, pluginContext);
            throw new GenerationException("落盘失败，已回滚 " + writtenItems.size() + " 项: " + e.getMessage(), e);
        }
    }

    /**
     * page + sections 落盘（快照全量语义，见方法组 javadoc）。
     */
    private void persistPage(com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage page,
                             String domainId, String moduleName, IPluginContext pluginContext) {
        // ① pages：既有 + 本批（同 id 覆盖）→ replaceAll 整体写（差集删除不丢既有）
        com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopPageStore pageStore //
                = com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopPageStore
                .create(domainId, moduleName);
        List<com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage> allPages = new ArrayList<>();
        for (com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage existing : pageStore.listAll()) {
            if (!existing.identityValue().equals(page.identityValue())) {
                allPages.add(existing);
            }
        }
        // 追加页排到末尾（sortOrder = 既有页数）
        page.sortOrder = allPages.size();
        allPages.add(page);
        pageStore.replaceAll(pluginContext, Optional.empty(), allPages);

        // ② sections：self-management 路径逐个写（doSaveModule 同款），差集保留既有
        com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopSectionStore sectionStore //
                = com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopSectionStore
                .create(domainId, moduleName);
        com.qlangtech.tis.util.UploadPluginMeta selfManagementMeta //
                = com.qlangtech.tis.plugin.ontology.workshop.store.AbstractWorkshopEntityStore
                .createSelfManagementMeta(domainId, moduleName);
        Set<String> keepSectionIds = new java.util.HashSet<>();
        for (com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopSection existing //
                : sectionStore.listAll()) {
            keepSectionIds.add(existing.identityValue());
        }
        for (com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopSection section : page.sections) {
            section.manipuldateProcess(pluginContext, selfManagementMeta, Optional.empty());
            keepSectionIds.add(section.identityValue());
        }
        sectionStore.deleteNotIn(keepSectionIds);
    }

    private static int total(GenerationBatch batch) {
        return batch.variables().size() + batch.actions().size() + batch.widgets().size();
    }

    /**
     * 变量落盘：{@code ...store.WorkshopVariableStore} 已整文件注释（非活链路），
     * 活链路是 {@link WorkshopVariable.WorkshopVariableStoreGetter}。meta 须带
     * domain + workshop + identity 三个 extraParam（domain/workshop 是变量
     * {@code manipuldateProcess} 的取值来源，缺了会静默写错目录）。
     */
    private void saveVariable(String domainId, String moduleName,
                              IPluginContext pluginContext, WorkshopVariable variable) {
        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(
                        com.qlangtech.tis.util.UploadPluginMeta.create(ONTOLOGY)
                                .putExtraParams(OntologyDomain.NAME_ONTOLOGY_DOMAIN, domainId)
                                .putExtraParams(OntologyDomain.KEY_WORKSHOP, moduleName)
                                .putExtraParams(IdentityName.PLUGIN_IDENTITY_NAME, variable.getName()))
                .setPersistence();
        IPluginStore<WorkshopVariable> store = new WorkshopVariable.WorkshopVariableStoreGetter()
                .getPluginStore(meta, Optional.of(moduleName));
        store.setPlugins(pluginContext, Optional.empty(),
                java.util.Collections.singletonList(new Descriptor.ParseDescribable<>(variable)), false);
        // 进程内插件缓存不清，后续 loadAll/loadDetail 命中旧值
        store.cleanPlugins();
    }

    /**
     * 补偿：逆序删除本次新增实体（变量删文件 + 清缓存；Action 删三文件链产物；
     * widget 走 store.delete；page/section 走各自 store.delete）。
     */
    private void rollback(List<WrittenItem> writtenItems, String domainId,
                          String moduleName, IPluginContext pluginContext) {
        for (int i = writtenItems.size() - 1; i >= 0; i--) {
            WrittenItem item = writtenItems.get(i);
            try {
                switch (item.kind()) {
                    case "variable" -> {
                        File variableFile = new File(
                                new File(WorkshopModule.getWorkshopDir(domainId, moduleName),
                                        WorkshopVariable.VARIABLE_DIR_NAME),
                                item.identity() + ".xml");
                        FileUtils.deleteQuietly(variableFile);
                    }
                    case "action" -> deleteActionFiles(domainId, item.identity());
                    case "widget" -> WorkshopWidgetStore.create(domainId, moduleName)
                            .delete(pluginContext, Optional.empty(), item.identity());
                    case "page" -> com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopPageStore
                            .create(domainId, moduleName)
                            .delete(pluginContext, Optional.empty(), item.identity());
                    case "section" -> com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopSectionStore
                            .create(domainId, moduleName)
                            .delete(pluginContext, Optional.empty(), item.identity());
                    default -> logger.warn("unknown written kind: {}", item.kind());
                }
            } catch (Exception rollbackError) {
                // 补偿失败不再抛：主失败原因优先，回滚残留在日志里留痕
                logger.warn("rollback {} '{}' failed: {}", item.kind(), item.identity(),
                        rollbackError.getMessage());
            }
        }
        WorkshopModule.invalidateWorkshopData(domainId, moduleName);
    }

    /** Action 三文件（宿主 XML / form×2 / params XML）补偿删除 */
    private void deleteActionFiles(String domainId, String actionName) {
        File actionDir = OntologyDomain.getActionDir(domainId);
        FileUtils.deleteQuietly(new File(actionDir, Descriptor.getPluginFileName(actionName)));
        File formDir = new File(actionDir,
                com.qlangtech.tis.plugin.ontology.impl.action.ActionFormDescriptorBuilder.KEY_FORM_SUB_DIR);
        FileUtils.deleteQuietly(new File(formDir, actionName + ".groovy"));
        FileUtils.deleteQuietly(new File(formDir, actionName + ".json"));
        FileUtils.deleteQuietly(new File(new File(actionDir, "params"),
                Descriptor.getPluginFileName(actionName)));
    }
}
