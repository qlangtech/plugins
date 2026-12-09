package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Set;

/**
 * step-22：{@link DraftDependencyValidator} 规则逐条测试（纯内存，无环境依赖）。
 *
 * <p>规则锚点：
 * <ul>
 *   <li>规则 1 —— 被接受的 widget 引用了已否决的变量 / Action → 拦截且消息含双方身份；</li>
 *   <li>规则 2 —— 全部 widget 被否决 → 拦截（至少保留一个可见 widget）；</li>
 *   <li>否决 widget 本身无约束（规则 1 只沿「被引用项 → 引用方 widget」方向传播）；</li>
 *   <li>{@link DraftDependencyValidator#cascadeSkipIds} —— 只级联否决「引用了已否决项
 *       的被接受 widget」，不传染变量 / Action。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class TestDraftDependencyValidator {

    private static WorkshopDraftItem item(int id, WorkshopDraftItem.DraftKind kind, String name,
                                          List<String> varRefs, List<String> actionRefs, boolean selected) {
        WorkshopDraftItem i = new WorkshopDraftItem(id, kind, name, "", varRefs, actionRefs);
        i.setSelected(selected);
        return i;
    }

    /** 全选基线：2 变量 + 1 Action + 2 widget（表格引变量，按钮引 Action） */
    static List<WorkshopDraftItem> baseline() {
        return List.of( //
                item(1, WorkshopDraftItem.DraftKind.variable, "order_objects", List.of(), List.of(), true), //
                item(2, WorkshopDraftItem.DraftKind.variable, "date_range", List.of(), List.of(), true), //
                item(3, WorkshopDraftItem.DraftKind.action, "delete_order", List.of(), List.of(), true), //
                item(4, WorkshopDraftItem.DraftKind.widget, "order_table", List.of("order_objects"), List.of(), true), //
                item(5, WorkshopDraftItem.DraftKind.widget, "delete_button", List.of(), List.of("delete_order"), true));
    }

    // ──────────────────── 全选通过 ────────────────────

    @Test
    public void testAllAcceptedPasses() {
        Assert.assertTrue(DraftDependencyValidator.validate(baseline()).isEmpty());
    }

    // ──────────────────── 规则 1：否决被引用项 → 拦截 ────────────────────

    @Test
    public void testRejectReferencedVariableBlocked() {
        List<WorkshopDraftItem> items = List.of( //
                item(1, WorkshopDraftItem.DraftKind.variable, "order_objects", List.of(), List.of(), false), //
                item(2, WorkshopDraftItem.DraftKind.variable, "date_range", List.of(), List.of(), true), //
                item(3, WorkshopDraftItem.DraftKind.action, "delete_order", List.of(), List.of(), true), //
                item(4, WorkshopDraftItem.DraftKind.widget, "order_table", List.of("order_objects"), List.of(), true), //
                item(5, WorkshopDraftItem.DraftKind.widget, "delete_button", List.of(), List.of("delete_order"), true));

        List<String> violations = DraftDependencyValidator.validate(items);
        Assert.assertEquals(1, violations.size());
        Assert.assertTrue("消息应含引用方 widget", violations.get(0).contains("order_table"));
        Assert.assertTrue("消息应含被否决变量", violations.get(0).contains("order_objects"));
    }

    @Test
    public void testRejectReferencedActionBlocked() {
        List<WorkshopDraftItem> items = List.of( //
                item(1, WorkshopDraftItem.DraftKind.variable, "order_objects", List.of(), List.of(), true), //
                item(2, WorkshopDraftItem.DraftKind.variable, "date_range", List.of(), List.of(), true), //
                item(3, WorkshopDraftItem.DraftKind.action, "delete_order", List.of(), List.of(), false), //
                item(4, WorkshopDraftItem.DraftKind.widget, "order_table", List.of("order_objects"), List.of(), true), //
                item(5, WorkshopDraftItem.DraftKind.widget, "delete_button", List.of(), List.of("delete_order"), true));

        List<String> violations = DraftDependencyValidator.validate(items);
        Assert.assertEquals(1, violations.size());
        Assert.assertTrue(violations.get(0).contains("delete_button"));
        Assert.assertTrue(violations.get(0).contains("delete_order"));
    }

    /** 引用方 widget 也一并否决 → 通过（级联否决后的合法终态） */
    @Test
    public void testCascadedRejectPasses() {
        List<WorkshopDraftItem> items = List.of( //
                item(1, WorkshopDraftItem.DraftKind.variable, "order_objects", List.of(), List.of(), false), //
                item(2, WorkshopDraftItem.DraftKind.variable, "date_range", List.of(), List.of(), true), //
                item(3, WorkshopDraftItem.DraftKind.action, "delete_order", List.of(), List.of(), true), //
                item(4, WorkshopDraftItem.DraftKind.widget, "order_table", List.of("order_objects"), List.of(), false), //
                item(5, WorkshopDraftItem.DraftKind.widget, "delete_button", List.of(), List.of("delete_order"), true));

        Assert.assertTrue(DraftDependencyValidator.validate(items).isEmpty());
    }

    // ──────────────────── 规则 2：widget 全灭 → 拦截 ────────────────────

    @Test
    public void testAllWidgetsRejectedBlocked() {
        List<WorkshopDraftItem> items = List.of( //
                item(1, WorkshopDraftItem.DraftKind.variable, "order_objects", List.of(), List.of(), true), //
                item(2, WorkshopDraftItem.DraftKind.variable, "date_range", List.of(), List.of(), true), //
                item(3, WorkshopDraftItem.DraftKind.action, "delete_order", List.of(), List.of(), true), //
                item(4, WorkshopDraftItem.DraftKind.widget, "order_table", List.of("order_objects"), List.of(), false), //
                item(5, WorkshopDraftItem.DraftKind.widget, "delete_button", List.of(), List.of("delete_order"), false));

        List<String> violations = DraftDependencyValidator.validate(items);
        Assert.assertEquals("否决 widget 不触发规则 1（无引用方向约束），只剩规则 2",
                1, violations.size());
        Assert.assertTrue(violations.get(0).contains("widget"));
    }

    // ──────────────────── cascadeSkipIds ────────────────────

    @Test
    public void testCascadeOnlyAffectsReferencingWidgets() {
        // 否决 order_objects：引用它的 order_table 应进级联集合；
        // delete_button（引 Action）与两个变量/Action 不受传染
        List<WorkshopDraftItem> items = List.of( //
                item(1, WorkshopDraftItem.DraftKind.variable, "order_objects", List.of(), List.of(), false), //
                item(2, WorkshopDraftItem.DraftKind.variable, "date_range", List.of(), List.of(), true), //
                item(3, WorkshopDraftItem.DraftKind.action, "delete_order", List.of(), List.of(), true), //
                item(4, WorkshopDraftItem.DraftKind.widget, "order_table", List.of("order_objects"), List.of(), true), //
                item(5, WorkshopDraftItem.DraftKind.widget, "delete_button", List.of(), List.of("delete_order"), true));

        Set<Integer> cascade = DraftDependencyValidator.cascadeSkipIds(items);
        Assert.assertEquals(Set.of(4), cascade);
    }

    @Test
    public void testCascadeEmptyWhenNothingDangling() {
        Assert.assertTrue(DraftDependencyValidator.cascadeSkipIds(baseline()).isEmpty());
    }
}
