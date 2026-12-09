package com.qlangtech.tis.plugin.ontology.workshop.ai.model;

import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Workshop AI 生成向导（step-22）：「只出草稿、不落盘」阶段的产物聚合。
 *
 * <p>由 {@code WorkshopAIGenerator.generateDraft} 产出（选型 → 逐实例生成 → 页面拼装，
 * 三段全部内存态），持有活插件实例（{@link GenerationBatch} 内是 Describable 实体），
 * 因此<b>不能</b>序列化往返 —— 只能驻留在服务端 {@code WorkshopDraftRegistry}
 * （照 Infer 流程 {@code DeserializeOntologyRes} 的内存注册器口径），最终由
 * WorkshopModule 宿主的 {@code afterManipuldateProcess} 按 Step3 勾选结果过滤后落盘。
 *
 * @param batch              本批草稿实体（变量 / widget / Action）
 * @param page               按<b>全量</b>草稿 widget 拼装的默认页（勾选否决后须按选中
 *                           widget <b>重建</b>，不能直接复用 —— sectionId/sortOrder 依赖
 *                           widget 清单）
 * @param reusedObjectTypes  本批复用的本体对象类型名（仅摘要展示用）
 * @param widgetProfiles     widget profile 表（impl FQCN → profile；否决后重建页时
 *                           复用，避免宿主侧再依赖 generator/promptBuilder）
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public record DraftArtifact(
        GenerationBatch batch,
        WorkshopPage page,
        List<String> reusedObjectTypes,
        Map<String, WidgetProfile> widgetProfiles) {

    public DraftArtifact {
        Objects.requireNonNull(batch, "batch can not be null");
        Objects.requireNonNull(page, "page can not be null");
        reusedObjectTypes = (reusedObjectTypes == null) ? List.of() : List.copyOf(reusedObjectTypes);
        widgetProfiles = (widgetProfiles == null) ? Map.of() : Map.copyOf(widgetProfiles);
    }

    /**
     * 按 Step3 勾选结果过滤批产物（否决项剔除）。勾选态以条目 {@code name} 为匹配键
     * （变量 = getName、Action = actionName、widget = id —— 装配口径见
     * {@code WorkshopAIGenerator#generateInstances}，批内 identity 已由整批终验保证唯一）。
     */
    public GenerationBatch filterByAccepted(List<WorkshopDraftItem> items) {
        Objects.requireNonNull(items, "items can not be null");
        Set<String> acceptedVars = acceptedNames(items, WorkshopDraftItem.DraftKind.variable);
        Set<String> acceptedActions = acceptedNames(items, WorkshopDraftItem.DraftKind.action);
        Set<String> acceptedWidgets = acceptedNames(items, WorkshopDraftItem.DraftKind.widget);
        return new GenerationBatch( //
                batch.variables().stream().filter((v) -> acceptedVars.contains(v.getName()))
                        .collect(Collectors.toList()), //
                batch.widgets().stream().filter((w) -> acceptedWidgets.contains(w.id))
                        .collect(Collectors.toList()), //
                batch.actions().stream().filter((a) -> acceptedActions.contains(a.actionName()))
                        .collect(Collectors.toList()));
    }

    private static Set<String> acceptedNames(List<WorkshopDraftItem> items,
                                             WorkshopDraftItem.DraftKind kind) {
        return items.stream().filter((i) -> i.getKind() == kind && i.isSelected())
                .map(WorkshopDraftItem::getName).collect(Collectors.toSet());
    }

    public String describeSummary() {
        return "变量 " + batch.variables().size() + " 个、Action " + batch.actions().size()
                + " 个、widget " + batch.widgets().size() + " 个、页面「" + page.displayName
                + "」（sections " + page.sections.size() + " 个）"
                + (reusedObjectTypes.isEmpty() ? StringUtils.EMPTY
                : "，复用对象类型 " + reusedObjectTypes.size() + " 个");
    }
}
