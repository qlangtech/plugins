package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

/**
 * step-22：{@link WorkshopDraftItem} 线格式契约测试（纯内存）。
 *
 * <p>锚点：
 * <ul>
 *   <li>{@code toJson() → parse()} round-trip（含 refs / selected）；</li>
 *   <li>POST JSON 缺 {@code selected} 字段 → 视为默认选中（InferenceParse 同款口径）；</li>
 *   <li>{@code identityValue()} = id 字符串（IdList 兜底存 val 契约）；</li>
 *   <li>非法 kind token 解析 → 明确报错。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class TestWorkshopDraftItem {

    @Test
    public void testJsonRoundTrip() {
        WorkshopDraftItem origin = new WorkshopDraftItem(7, WorkshopDraftItem.DraftKind.widget,
                "order_table", "订单列表", List.of("order_objects"), List.of("delete_order"));

        JSONObject json = origin.toJson();
        Assert.assertEquals(7, json.getIntValue("id"));
        Assert.assertEquals("widget", json.getString("kind"));
        Assert.assertEquals(Boolean.TRUE, json.getBoolean("selected"));

        WorkshopDraftItem parsed = WorkshopDraftItem.parse(json);
        Assert.assertEquals(origin.getId(), parsed.getId());
        Assert.assertEquals(origin.getKind(), parsed.getKind());
        Assert.assertEquals(origin.getName(), parsed.getName());
        Assert.assertEquals(origin.getSummary(), parsed.getSummary());
        Assert.assertEquals(origin.getVarRefs(), parsed.getVarRefs());
        Assert.assertEquals(origin.getActionRefs(), parsed.getActionRefs());
        Assert.assertEquals(origin.isSelected(), parsed.isSelected());
    }

    @Test
    public void testMissingSelectedDefaultsToTrue() {
        WorkshopDraftItem origin = new WorkshopDraftItem(3, WorkshopDraftItem.DraftKind.variable,
                "date_range", "OBJECT_SET", List.of(), List.of());
        JSONObject json = origin.toJson();
        json.remove("selected");

        WorkshopDraftItem parsed = WorkshopDraftItem.parse(json);
        Assert.assertTrue("POST JSON 缺 selected 应视为默认选中", parsed.isSelected());
    }

    @Test
    public void testIdentityValueIsIdString() {
        WorkshopDraftItem item = new WorkshopDraftItem(42, WorkshopDraftItem.DraftKind.action,
                "delete_order", "", List.of(), List.of());
        Assert.assertEquals("42", item.identityValue());
    }

    @Test
    public void testIllegalKindTokenRejected() {
        JSONObject json = new WorkshopDraftItem(1, WorkshopDraftItem.DraftKind.widget,
                "w", "", List.of(), List.of()).toJson();
        json.put("kind", "not_a_kind");
        try {
            WorkshopDraftItem.parse(json);
            Assert.fail("非法 kind 应拒绝");
        } catch (IllegalStateException expect) {
            Assert.assertTrue(expect.getMessage().contains("kind"));
        }
    }

    /**
     * 框架探针契约：tuplelist 列元数据装配（MultiItemsViewType.getElementPropertyKeys）
     * 以 {@code createDefault} 产物为样本做 commons-beanutils 属性枚举 —— 必须返回
     * 可实例化空壳且枚举不炸（曾因抛 UnsupportedOperationException 导致向导首屏/
     * 编辑回填整链报错）。此处镜像框架用法验证。
     */
    @Test
    public void testCreateDefaultProbeSupportsBeanIntrospection() throws Exception {
        Object probe = new WorkshopDraftItemCreatorFactory().createDefault(new JSONObject());
        Assert.assertNotNull(probe);
        java.beans.PropertyDescriptor[] descs //
                = org.apache.commons.beanutils.BeanUtilsBean2.getInstance()
                .getPropertyUtils().getPropertyDescriptors(probe);
        Assert.assertTrue("探针实例应可枚举出属性描述符", descs.length > 0);
        java.util.Set<String> names = new java.util.HashSet<>();
        for (java.beans.PropertyDescriptor d : descs) {
            names.add(d.getName());
        }
        Assert.assertTrue("应含行渲染所需的属性键",
                names.containsAll(java.util.List.of("id", "kind", "name", "summary", "selected")));
    }
}
