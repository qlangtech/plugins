package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.qlangtech.tis.plugin.ontology.workshop.ai.ConfigValidator.WidgetBinding;
import com.qlangtech.tis.plugin.ontology.workshop.widget.OntologyActionClickAction;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WidgetClickAction;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import org.apache.commons.lang3.StringUtils;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Workshop AI 生成向导（step-22）：从草稿实体提取「批内依赖引用」。
 *
 * <p>提取结果装配 {@code WorkshopDraftItem} 的 varRefs / actionRefs 载荷，供
 * {@code DraftDependencyValidator} 在 Step3 勾选否决后做依赖完整性校验。
 *
 * <ul>
 *   <li>widget → 变量：复用 {@link ConfigValidator#extractBindings}（规则表驱动，
 *       与整批终验同一口径，已覆盖嵌套路径）；Action 落盘实体（{@code GeneratedAction}）
 *       不引用批内其它实例，引用集恒空。</li>
 *   <li>widget → Action：递归遍历 widget 对象图里的 {@link WidgetClickAction} 多态节点，
 *       {@link OntologyActionClickAction#actionId} 即批内 Action identity
 *       （其余 ClickAction 变体 —— URL/事件/导出 —— 不引用批内实例）。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class DraftRefsExtractor {

    private DraftRefsExtractor() {
    }

    /**
     * @param widgetId widget identity（既是 binding 记账键，也是错误定位）
     * @return 该 widget 引用的批内变量 identity 清单（去重保序；规则表外 widget → 空）
     */
    public static List<String> extractVarRefs(String widgetId, WorkshopWidget widget) {
        Objects.requireNonNull(widget, "widget can not be null");
        List<String> result = new ArrayList<>();
        for (WidgetBinding b : ConfigValidator.extractBindings(widgetId, widget)) {
            if (!result.contains(b.varId())) {
                result.add(b.varId());
            }
        }
        return result;
    }

    /**
     * @return 该 widget 对象图里引用的批内 Action identity 清单（去重保序）
     */
    public static List<String> extractActionRefs(WorkshopWidget widget) {
        Objects.requireNonNull(widget, "widget can not be null");
        List<String> result = new ArrayList<>();
        for (WidgetClickAction click : findClickActions(widget, Collections.newSetFromMap(new IdentityHashMap<>()))) {
            if (click instanceof OntologyActionClickAction ontAction
                    && StringUtils.isNotEmpty(ontAction.actionId) && !result.contains(ontAction.actionId)) {
                result.add(ontAction.actionId);
            }
        }
        return result;
    }

    /**
     * 递归遍历对象图收集 {@link WidgetClickAction} 实例。只走 public 非静态字段、
     * 跳过 JDK 集合之外的常见不可达类型；{@code visited} 按对象身份防环。
     */
    private static List<WidgetClickAction> findClickActions(Object node, Set<Object> visited) {
        List<WidgetClickAction> result = new ArrayList<>();
        if (node == null || !visited.add(node)) {
            return result;
        }
        if (node instanceof WidgetClickAction click) {
            result.add(click);
            // ClickAction 自身不再下钻（其字段是 url/事件名等标量）
            return result;
        }
        Class<?> clazz = node.getClass();
        if (clazz.isPrimitive() || clazz.getName().startsWith("java.") || clazz.getName().startsWith("javax.")) {
            return result;
        }
        for (Field field : clazz.getFields()) {
            if (Modifier.isStatic(field.getModifiers())) {
                continue;
            }
            Object val;
            try {
                val = field.get(node);
            } catch (IllegalAccessException e) {
                continue;
            }
            if (val == null) {
                continue;
            }
            if (val instanceof List<?> list) {
                for (Object el : list) {
                    result.addAll(findClickActions(el, visited));
                }
            } else if (val instanceof WorkshopWidget || field.getType().getName()
                    .startsWith("com.qlangtech.tis.plugin.ontology.workshop")) {
                result.addAll(findClickActions(val, visited));
            }
        }
        return result;
    }
}
