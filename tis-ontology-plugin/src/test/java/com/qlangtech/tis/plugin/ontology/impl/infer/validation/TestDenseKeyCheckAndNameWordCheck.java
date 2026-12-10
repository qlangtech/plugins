package com.qlangtech.tis.plugin.ontology.impl.infer.validation;

import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

/**
 * {@link DenseKeyCheck} / {@link NameWordCheck} 纯函数单测。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class TestDenseKeyCheckAndNameWordCheck {

    private static List<Object> nums(Number... vals) {
        return Arrays.<Object>asList(vals);
    }

    // ---------------- DenseKeyCheck ----------------

    @Test
    public void denseKeyInRange() {
        // FK 值全部落在 key 样本 [1, 100] 区间内 → 稠密
        Assert.assertTrue(DenseKeyCheck.isDenseKey(nums(5, 20, 50), nums(1, 50, 100)));
    }

    @Test
    public void sparseKeyOutOfRange() {
        // FK 值大半越过 key 样本区间 → 非稠密
        Assert.assertFalse(DenseKeyCheck.isDenseKey(nums(500, 600, 700), nums(1, 50, 100)));
    }

    @Test
    public void nonNumericFkReturnsNull() {
        // FK 非全数值 → 占比无定义 → null
        List<Object> fk = Arrays.<Object>asList(1, "abc", 3);
        Assert.assertNull(DenseKeyCheck.isDenseKey(fk, nums(1, 2, 3)));
    }

    @Test
    public void nonNumericKeyReturnsNull() {
        Assert.assertNull(DenseKeyCheck.isDenseKey(nums(1, 2), Arrays.<Object>asList("a", "b")));
    }

    @Test
    public void emptyOrNullReturnsNull() {
        Assert.assertNull(DenseKeyCheck.isDenseKey(Arrays.asList(), nums(1)));
        Assert.assertNull(DenseKeyCheck.isDenseKey(null, nums(1)));
    }

    // ---------------- NameWordCheck ----------------

    @Test
    public void sharesEntityWord() {
        // user_id vs users.id：剔除通用词 id 后，user/user 单复数归一命中
        Assert.assertTrue(NameWordCheck.namesShareAWord("user_id", "id", "users"));
        Assert.assertTrue(NameWordCheck.namesShareAWord("user_id", "user_id", "customers"));
    }

    @Test
    public void camelCaseSplit() {
        Assert.assertTrue(NameWordCheck.namesShareAWord("custId", "cust_no", "customers"));
    }

    @Test
    public void genericWordOnlyNamesDoNotMatch() {
        // order_no vs customer_no：剔除 no 后只剩 order / customer，不共享（表名也不共享）
        Assert.assertFalse(NameWordCheck.namesShareAWord("order_no", "customer_no", "line_items"));
        // 纯通用词列名：id vs pk 不构成名字证据
        Assert.assertFalse(NameWordCheck.namesShareAWord("id", "pk", null));
    }

    @Test
    public void singularForms() {
        Assert.assertTrue(NameWordCheck.namesShareAWord("categories_id", "category_id", null));
        Assert.assertTrue(NameWordCheck.namesShareAWord("category_id", "categories", null));
    }

    @Test
    public void noSharedWord() {
        // prod_category_id vs cust_id：无共享实义词 → coincidence guard 触发条件之一
        Assert.assertFalse(NameWordCheck.namesShareAWord("prod_category_id", "cust_id", "customers"));
    }
}
