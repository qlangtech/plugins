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
import java.util.List;

/**
 * key 列稠密判定 —— auto-ontology {@code semantic_fk.py} {@code _DENSE_KEY_SHARE}
 * 的简化纯函数版：当 key 侧样本覆盖了 FK 值域的绝大部分区间时，containment
 * 对几乎任何同域 FK 都会通过（如 {@code products.prod_category_id} 落进稠密的
 * {@code customers.cust_id}），值域证据此时不构成确认信号，须走 coincidence guard。
 *
 * <p>v1 简化：复用两侧已缓存的采样样本（零额外 SQL），以「FK 数值样本落在
 * key 样本 [min, max] 区间内的占比」近似 auto-ontology 的 dense share 定义。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public final class DenseKeyCheck {

    /**
     * key 样本覆盖 FK 值域占比达到该值即视为稠密——此时 containment 无论
     * FK 真正指向什么都会通过。
     */
    public static final double DENSE_KEY_SHARE = 0.9;

    private DenseKeyCheck() {
    }

    /**
     * @return key 是否稠密；FK 值并非全为数值（占比无定义）时返回 {@code null}
     */
    public static Boolean isDenseKey(List<Object> fkValues, List<Object> keyValues) {
        if (fkValues == null || keyValues == null || fkValues.isEmpty() || keyValues.isEmpty()) {
            return null;
        }
        List<BigDecimal> fkNumbers = fkValues.stream().map(ContainmentCheckNumeric::parse).toList();
        if (fkNumbers.stream().anyMatch(java.util.Objects::isNull)) {
            return null;
        }
        List<BigDecimal> keyNumbers = keyValues.stream().map(ContainmentCheckNumeric::parse).toList();
        if (keyNumbers.stream().anyMatch(java.util.Objects::isNull)) {
            // key 侧非纯数值：区间无定义
            return null;
        }
        BigDecimal keyMin = keyNumbers.stream().min(BigDecimal::compareTo).orElse(null);
        BigDecimal keyMax = keyNumbers.stream().max(BigDecimal::compareTo).orElse(null);
        if (keyMin == null || keyMax == null) {
            return null;
        }
        long inRange = fkNumbers.stream()
                .filter(n -> n.compareTo(keyMin) >= 0 && n.compareTo(keyMax) <= 0)
                .count();
        return (double) inRange / fkNumbers.size() >= DENSE_KEY_SHARE;
    }

    /**
     * 数值解析的统一入口（借 {@code ContainmentCheck} 的实现口径）。
     */
    private static final class ContainmentCheckNumeric {
        static BigDecimal parse(Object v) {
            if (v instanceof Number n) {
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
    }
}
