package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import org.apache.commons.collections.CollectionUtils;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Workshop AI 生成向导（step-22）：Step3 勾选否决后的依赖完整性校验（服务端为墙）。
 *
 * <p>前端在勾选变化时做即时提示并提供「级联否决引用方」辅助按钮；最终提交以
 * 回传的 selected 集合为准，由本校验器把关（拦截并给出可读消息，前端删除确认处展示）。
 *
 * <p>规则：
 * <ol>
 *   <li>被接受的 widget 引用的批内变量 / Action 必须同样被接受 —— 引用了已否决项
 *       → 拦截并列出引用方（widget 侧不做此约束，page 重建时自动剔除被否决 widget）；</li>
 *   <li>全部 widget 被否决 → 拦截（模块至少要有一个可见 widget）。</li>
 * </ol>
 *
 * <p>引用命名空间：变量 = {@code WorkshopVariable#getName()}、Action =
 * {@code actionName()}、widget = {@code id} —— 与 {@code WorkshopDraftItem#getName}
 * 的装配口径一致（widget 条目 name 即 widget id，title 进 summary）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public final class DraftDependencyValidator {

    private DraftDependencyValidator() {
    }

    /**
     * @return 违规消息清单；空 = 通过
     */
    public static List<String> validate(List<WorkshopDraftItem> items) {
        Objects.requireNonNull(items, "items can not be null");
        List<String> errors = new ArrayList<>();

        Map<Boolean, Set<WorkshopDraftItem.DraftKind>> selectedKinds = items.stream()
                .collect(Collectors.partitioningBy(WorkshopDraftItem::isSelected,
                        Collectors.mapping(WorkshopDraftItem::getKind, Collectors.toSet())));

        // 规则 2：至少保留一个 widget
        if (!selectedKinds.get(true).contains(WorkshopDraftItem.DraftKind.widget)) {
            errors.add("全部 widget 已被否决，模块至少要保留一个可见 widget");
        }

        // 规则 1：被接受 widget 的批内引用必须同样被接受
        Set<String> acceptedVarNames = identitySet(items, WorkshopDraftItem.DraftKind.variable, true);
        Set<String> acceptedActionNames = identitySet(items, WorkshopDraftItem.DraftKind.action, true);
        for (WorkshopDraftItem item : items) {
            if (!item.isSelected() || item.getKind() != WorkshopDraftItem.DraftKind.widget) {
                continue;
            }
            for (String varName : item.getVarRefs()) {
                if (!acceptedVarNames.contains(varName)) {
                    errors.add("widget「" + item.getName() + "」引用的变量「" + varName + "」已被否决，"
                            + "请一并否决该 widget 或撤销对应变量的否决");
                }
            }
            for (String actionName : item.getActionRefs()) {
                if (!acceptedActionNames.contains(actionName)) {
                    errors.add("widget「" + item.getName() + "」引用的 Action「" + actionName + "」已被否决，"
                            + "请一并否决该 widget 或撤销对应 Action 的否决");
                }
            }
        }
        return errors;
    }

    /**
     * 「级联否决」辅助：给定当前勾选集合，计算把所有「引用了已否决项的被接受 widget」
     * 一并置为否决后的完整否决 id 集合（前端一键级联用；服务端最终校验不受它影响）。
     *
     * @return 需要追加否决的条目 id（不含用户已手动否决的）；空 = 无需级联
     */
    public static Set<Integer> cascadeSkipIds(List<WorkshopDraftItem> items) {
        Objects.requireNonNull(items, "items can not be null");
        Set<String> acceptedVarNames = identitySet(items, WorkshopDraftItem.DraftKind.variable, true);
        Set<String> acceptedActionNames = identitySet(items, WorkshopDraftItem.DraftKind.action, true);
        Set<Integer> result = new HashSet<>();
        boolean changed = true;
        // 级联可能引发链式（widget A 否决后其引用消失不影响其它条目，但 widget 否决
        // 不会传染变量/Action —— 只有一条传播方向：被引用项否决 → 引用方 widget 否决），
        // 单趟即可，这里仍用收敛循环防御后续规则扩展。
        while (changed) {
            changed = false;
            for (WorkshopDraftItem item : items) {
                if (!item.isSelected() || item.getKind() != WorkshopDraftItem.DraftKind.widget
                        || result.contains(item.getId())) {
                    continue;
                }
                boolean dangling = item.getVarRefs().stream().anyMatch((v) -> !acceptedVarNames.contains(v))
                        || item.getActionRefs().stream().anyMatch((a) -> !acceptedActionNames.contains(a));
                if (dangling) {
                    result.add(item.getId());
                    changed = true;
                }
            }
        }
        if (CollectionUtils.isNotEmpty(result)) {
            // 级联后可能触发规则 2（widget 全灭）——交由最终提交时 validate 拦截，
            // 这里只给出条目集合，不做二次判定。
        }
        return result;
    }

    private static Set<String> identitySet(List<WorkshopDraftItem> items,
                                           WorkshopDraftItem.DraftKind kind, boolean selected) {
        return items.stream()
                .filter((i) -> i.getKind() == kind && i.isSelected() == selected)
                .map(WorkshopDraftItem::getName)
                .collect(Collectors.toSet());
    }
}
