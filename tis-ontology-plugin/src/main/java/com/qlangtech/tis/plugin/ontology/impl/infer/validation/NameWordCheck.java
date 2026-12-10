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

import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 列名/表名词共享判定 —— auto-ontology {@code semantic_fk.py}
 * {@code _names_share_a_word} / {@code _GENERIC_NAME_WORDS} 的移植。
 *
 * <p>coincidence guard 的另一半信号：FK 列名与 key 列名（或 key 表名）共享
 * 一个实义词时（{@code user_id} vs {@code users.id}），即使 key 稠密、值域
 * 巧合命中，名字证据仍在；完全不共享时才升级为「疑似巧合」。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public final class NameWordCheck {

    /**
     * 任何 key 名都可能带的词——共享它们不说明任何实体关联。
     */
    static final Set<String> GENERIC_NAME_WORDS = Set.of(
            "id", "ids", "key", "pk", "fk", "code", "no", "num", "number", "the", "of");

    private static final Pattern CAMEL_BOUNDARY = Pattern.compile("(?<=[a-z0-9])(?=[A-Z])");
    private static final Pattern TOKEN_SPLIT = Pattern.compile("[^a-z0-9]+");

    private NameWordCheck() {
    }

    /**
     * FK 列名与 key 列名 / key 侧表名是否共享一个实义词。
     *
     * @param fkName          FK 侧列名（如 {@code user_id}）
     * @param keyName         key 侧列名（如 {@code id}）
     * @param keySideTablename key 侧表名（如 {@code users}），可空
     */
    public static boolean namesShareAWord(String fkName, String keyName, String keySideTablename) {
        Set<String> fkWords = meaningfulWords(fkName);
        if (fkWords.isEmpty()) {
            return false;
        }
        Set<String> keyWords = meaningfulWords(keyName);
        if (keySideTablename != null) {
            keyWords.addAll(meaningfulWords(keySideTablename));
        }
        return fkWords.stream().anyMatch(keyWords::contains);
    }

    /**
     * 小写实义词集合：camel 边界切分 → 非字母数字切分 → 剔除通用词 → 单复数归一。
     */
    private static Set<String> meaningfulWords(String name) {
        if (name == null || name.isBlank()) {
            return Set.of();
        }
        String words = CAMEL_BOUNDARY.matcher(name).replaceAll("_").toLowerCase(Locale.ROOT);
        return Arrays.stream(TOKEN_SPLIT.split(words))
                .filter(w -> !w.isEmpty())
                .filter(w -> !GENERIC_NAME_WORDS.contains(w))
                .map(NameWordCheck::singularize)
                .collect(Collectors.toCollection(HashSet::new));
    }

    /**
     * 极简单复数归一：{@code categories → category}、{@code users → user}。
     */
    private static String singularize(String word) {
        if (word.endsWith("ies") && word.length() > 3) {
            return word.substring(0, word.length() - 3) + "y";
        }
        if (word.endsWith("s") && !word.endsWith("ss") && word.length() > 1) {
            return word.substring(0, word.length() - 1);
        }
        return word;
    }
}
