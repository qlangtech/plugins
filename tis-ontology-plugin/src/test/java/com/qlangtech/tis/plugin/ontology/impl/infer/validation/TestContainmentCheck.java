package com.qlangtech.tis.plugin.ontology.impl.infer.validation;

import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * {@link ContainmentCheck} 纯函数单测 —— 无 DB 依赖。
 * 覆盖 fk_values.py 移植语义的关键分支：数值/文本双路径、padding trim、
 * 截断 ceiling、全越界、空侧、阈值边界。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class TestContainmentCheck {

    private static List<Object> nums(Number... vals) {
        return Arrays.<Object>asList(vals);
    }

    private static List<Object> strs(String... vals) {
        return Arrays.<Object>asList(vals);
    }

    @Test
    public void numericExactMatch() {
        // FK: 1,2,3 全在 key 中
        Double ratio = ContainmentCheck.containment(nums(1, 2, 3), nums(1, 2, 3, 4, 5), 1000);
        Assert.assertNotNull(ratio);
        Assert.assertEquals(1.0, ratio, 1e-9);
    }

    @Test
    public void textFkFindsNumericKey() {
        // 存进文本 FK 列的 "42" 也能命中数值 key 的 42（_comparable 数值路径）
        Double ratio = ContainmentCheck.containment(strs("1", "42"), nums(1, 42, 99), 1000);
        Assert.assertNotNull(ratio);
        Assert.assertEquals(1.0, ratio, 1e-9);
    }

    @Test
    public void paddedTextTrimmed() {
        // " nm0000288"（带前导空格）命中 "nm0000288"
        Double ratio = ContainmentCheck.containment(strs(" nm0000288"), strs("nm0000288", "nm0000001"), 1000);
        Assert.assertNotNull(ratio);
        Assert.assertEquals(1.0, ratio, 1e-9);
        Assert.assertTrue(ContainmentCheck.isPadded(strs(" nm0000288")));
        Assert.assertFalse(ContainmentCheck.isPadded(strs("nm0000288")));
    }

    @Test
    public void truncatedKeyCeilingFiltersBeyondRange() {
        // key 样本量 == limit（截断态）：key 最大值 50 是 ceiling——
        // FK 值 45 在范围内但不在 key 中，计入分母（拉低占比）；
        // FK 值 500 超过 ceiling，被过滤出分母（不计入）
        List<Object> key = nums(10, 20, 30, 40, 50);
        Double ratio = ContainmentCheck.containment(nums(45, 500), key, 5);
        Assert.assertNotNull(ratio);
        Assert.assertEquals(0.0, ratio, 1e-9);
    }

    @Test
    public void truncatedKeyValueBeyondCeilingNotCounted() {
        // key 截断在 50：FK 值 500 越过 ceiling 被过滤，FK 值 10 命中 → 100%
        List<Object> key = nums(10, 20, 30, 40, 50);
        Double ratio = ContainmentCheck.containment(nums(10, 500), key, 5);
        Assert.assertNotNull(ratio);
        Assert.assertEquals(1.0, ratio, 1e-9);
    }

    @Test
    public void fullKeyEveryFkValueMustBePresent() {
        // key 样本量 < limit（全量态）：FK 中不在 key 的值直接拉低占比
        Double ratio = ContainmentCheck.containment(nums(1, 2, 999), nums(1, 2, 3, 4), 1000);
        Assert.assertNotNull(ratio);
        Assert.assertEquals(2.0 / 3.0, ratio, 1e-9);
    }

    @Test
    public void allFkBeyondTruncatedRangeReturnsNull() {
        // 全部 FK 值越过 key 截断 ceiling → 无物可比 → null（SKIPPED 语义）
        List<Object> key = nums(1, 2, 3);
        Double ratio = ContainmentCheck.containment(nums(100, 200), key, 3);
        Assert.assertNull(ratio);
    }

    @Test
    public void emptyEitherSideReturnsNull() {
        Assert.assertNull(ContainmentCheck.containment(Collections.emptyList(), nums(1, 2), 1000));
        Assert.assertNull(ContainmentCheck.containment(nums(1, 2), Collections.emptyList(), 1000));
        Assert.assertNull(ContainmentCheck.containment(null, nums(1, 2), 1000));
        Assert.assertNull(ContainmentCheck.containment(nums(1, 2), null, 1000));
    }

    @Test
    public void orphanRowsToleratedAtThreshold() {
        // 90% 边界：10 个 FK 值 9 个命中（1 个孤儿行）→ 恰好达 MIN_CONTAINMENT
        List<Object> key = nums(1, 2, 3, 4, 5, 6, 7, 8, 9);
        List<Object> fk = nums(1, 2, 3, 4, 5, 6, 7, 8, 9, 999);
        Double ratio = ContainmentCheck.containment(fk, key, 1000);
        Assert.assertNotNull(ratio);
        Assert.assertEquals(0.9, ratio, 1e-9);
        Assert.assertTrue(ratio >= ContainmentCheck.MIN_CONTAINMENT);
    }

    @Test
    public void belowThreshold() {
        // 50% 命中 → 低于 0.9 → WEAK 语义
        Double ratio = ContainmentCheck.containment(nums(1, 2), nums(1, 88), 1000);
        Assert.assertNotNull(ratio);
        Assert.assertEquals(0.5, ratio, 1e-9);
        Assert.assertTrue(ratio < ContainmentCheck.MIN_CONTAINMENT);
    }
}
