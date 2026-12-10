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
package com.qlangtech.tis.plugin.ontology.impl.infer.validation;

import java.math.BigDecimal;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 两侧「升序 distinct 采样值」的包含率比对 —— NVIDIA auto-ontology
 * {@code auto_ontology/semantic/fk_values.py} {@code containment()} 的纯函数移植。
 *
 * <p>两侧都只存各自最低的 N 个 distinct 值（采样截断），所以比对被限制在 key 侧
 * 样本覆盖的值域内：FK 值高于 key 侧最高存储值时，可能存在于 key 列、只是越过了
 * 截断线。当 key 侧样本不足 {@code limit} 条时它就是全量，此时每个 FK 值都必须找到。
 *
 * <p>纯函数、无 IO —— 可脱离数据库单测。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public final class ContainmentCheck {

    /**
     * key 侧须包含的 FK 可比值占比下限。低于 1.0 是为了容忍少量孤儿行
     * （数据加载场景下常态），不至于掩盖真实匹配。
     */
    public static final double MIN_CONTAINMENT = 0.9;

    /**
     * 与采样 SQL {@code SELECT DISTINCT ... LIMIT N} 对应的样本上限——
     * key 侧样本量达到该值即视为「被截断」，启用 ceiling 过滤。
     */
    public static final int SAMPLE_LIMIT = 1000;

    private ContainmentCheck() {
    }

    /**
     * FK 可比值中被 key 包含的占比；无物可比时返回 {@code null}。
     *
     * <p>返回 {@code null} 的情形：任一侧为空；截断 ceiling 过滤后 FK 剩空
     * （全部 FK 值都越过 key 侧存储值域）。
     *
     * @param fkValues  FK 列采样值（升序 distinct）
     * @param keyValues key 列采样值（升序 distinct）
     * @param limit     key 侧采样上限（与取样 SQL 的 LIMIT 一致）
     */
    public static Double containment(List<Object> fkValues, List<Object> keyValues, int limit) {
        if (fkValues == null || keyValues == null || fkValues.isEmpty() || keyValues.isEmpty()) {
            return null;
        }
        ComparablePair pair = comparable(fkValues, keyValues);
        List<Object> fk = pair.fk();
        Set<Object> present = new HashSet<>(pair.key());
        if (keyValues.size() >= limit) {
            // key 侧样本被截断：ceiling 取「未 trim 的渲染文本」的最大值——
            // 样本按存储文本排序（padding 也在内），trim 后的值未必还在原位。
            // 样本中存在的值无论排序位置如何都算命中。
            Object ceiling = present.stream()
                    .filter(Objects::nonNull)
                    .max((a, b) -> (a instanceof Number) && (b instanceof Number)
                            ? Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue())
                            : String.valueOf(a).compareTo(String.valueOf(b)))
                    .orElse(null);
            if (ceiling == null) {
                return null;
            }
            fk = fk.stream()
                    .filter(v -> present.contains(v) || compareAsc(v, ceiling) <= 0)
                    .toList();
        }
        if (fk.isEmpty()) {
            return null;
        }
        long matched = fk.stream().filter(present::contains).count();
        return (double) matched / fk.size();
    }

    /**
     * 任一文本值带前后空格（仅空格字符，与 SQL 单参 TRIM 语义一致）。
     */
    public static boolean isPadded(List<Object> values) {
        if (values == null) {
            return false;
        }
        return values.stream().anyMatch(v -> v instanceof String s && !s.equals(s.stripLeading().stripTrailing()));
    }

    /**
     * 把两侧放进 key 侧样本被截断时的同一排序口径。
     *
     * <p>key 列是数值且每个 FK 值都可读作数值时走数值路径（存进文本 FK 的
     * {@code "42"} 也能命中 {@code 42}）；否则走渲染文本路径（空格 trim），
     * 这也是文本 key 采样排序的口径。
     */
    private static ComparablePair comparable(List<Object> fkValues, List<Object> keyValues) {
        boolean keyNumeric = keyValues.stream().allMatch(v -> v instanceof Number);
        if (keyNumeric && !keyValues.isEmpty()) {
            List<Object> fkNumbers = fkValues.stream().map(ContainmentCheck::asNumber).toList();
            if (fkNumbers.stream().allMatch(Objects::nonNull)) {
                // 两侧统一归一为 BigDecimal——HashSet.contains 依赖 equals/hashCode，
                // Integer 与 BigDecimal 跨类型永不相等，必须同型
                List<Object> keyNumbers = keyValues.stream().map(ContainmentCheck::asNumber).toList();
                return new ComparablePair(fkNumbers, keyNumbers);
            }
        }
        return new ComparablePair(
                fkValues.stream().map(ContainmentCheck::renderTrimmed).toList(),
                keyValues.stream().map(ContainmentCheck::renderTrimmed).toList());
    }

    private static Object renderTrimmed(Object v) {
        if (v instanceof Number) {
            return v;
        }
        String s = String.valueOf(v);
        return s.stripLeading().stripTrailing();
    }

    /**
     * 数值解析：{@code int}/{@code long}/{@code double}/{@code BigDecimal} 原样归一为
     * {@code BigDecimal}（数值路径统一比较口径）；字符串先试整数再试小数；
     * 解析失败返回 {@code null}（调用方据此判定「不可比」走文本路径）。
     */
    private static Object asNumber(Object v) {
        if (v instanceof Number n) {
            if (n instanceof BigDecimal bd) {
                return bd;
            }
            return new BigDecimal(n.toString());
        }
        if (v instanceof String s) {
            try {
                return new BigDecimal(s.trim());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    /**
     * 同型两值的升序比较（数值按值、文本按字典序）；跨型调用方不应触发。
     */
    private static int compareAsc(Object a, Object b) {
        if ((a instanceof Number) && (b instanceof Number)) {
            return Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue());
        }
        return String.valueOf(a).compareTo(String.valueOf(b));
    }

    private record ComparablePair(List<Object> fk, List<Object> key) {
    }

}
