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

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.TISJsonSchema;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Optional;

/**
 * coincidence guard 的二次语义判断接缝 —— auto-ontology
 * {@code semantic_fk.py} {@code _MEANING_SYSTEM_PROMPT} 模式的移植。
 *
 * <p>当 key 列稠密（containment 对几乎任何 FK 都会通过）且两侧列名不共享
 * 实义词时，由「只看名字和描述、<b>不给数据值</b>」的 LLM 判断 FK 引用是否
 * 在语义上成立。
 *
 * <p>之所以抽成函数式接缝而不是直接注入 {@link LLMProvider}：
 * {@code LLMProvider.chatJson} 是 {@code final} 方法，Mockito（mockito-core）
 * 无法打桩——测试用假实现注入即可覆盖全部分支。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public interface MeaningJudge {

    /**
     * 判断「源列作为 FK 指向目标列」在语义上是否成立。
     *
     * @return Pair(true/false, 判断理由)；判断过程失败返回 Pair(false, 失败说明)
     */
    Pair<Boolean, String> judge(String srcTable, String srcCol, String srcDesc,
                                String tgtTable, String tgtCol, String tgtDesc);

    String SYSTEM_PROMPT = """
            你检查一条在关系数据库中推断出的外键关系。只凭语义判断：依据给出的列名、表名与描述。\
            刻意不展示任何数据值：目标键几乎包含了外键值域内的所有值，无论该列实际指向什么，值都会重叠。

            请判断：源列的每个取值是否像外键那样，标识目标表中的一行。\
            以角色命名的列（如 winner、captain、manager）也可以指向扮演该角色的实体。\
            不确定时回答 false。""";

    /**
     * 生产实现：走 {@link LLMProvider#chatJson} 非流式（4 参重载）JSON 输出。
     */
    static MeaningJudge forLlmProvider(LLMProvider llmProvider) {
        return (srcTable, srcCol, srcDesc, tgtTable, tgtCol, tgtDesc) -> {
            try {
                JSONObject userPayload = new JSONObject();
                userPayload.put("source", columnJson(srcTable, srcCol, srcDesc));
                userPayload.put("target", columnJson(tgtTable, tgtCol, tgtDesc));
                userPayload.put("question", "source 列是否作为外键引用 target 列？");

                TISJsonSchema.Builder schemaBuilder = TISJsonSchema.Builder
                        .create("fk_meaning_judgement", Optional.empty());
                schemaBuilder.addProperty("references", TISJsonSchema.FieldType.Boolean,
                                "source 列是否作为外键标识 target 表中的一行（true/false）");
                schemaBuilder.addProperty("rationale", TISJsonSchema.FieldType.String, "判断理由");
                TISJsonSchema schema = schemaBuilder.build();

                LLMProvider.LLMResponse response = llmProvider.chatJson(IAgentContext.createNull(),
                        new UserPrompt("Semantic FK meaning judgement", userPayload.toJSONString()),
                        Collections.singletonList(SYSTEM_PROMPT), schema);
                if (!response.isSuccess()) {
                    return Pair.of(false, "LLM语义判断失败:"
                            + (response.getErrorMessage() != null ? response.getErrorMessage() : "no response"));
                }
                JSONObject jsonContent = response.getJsonContent();
                if (jsonContent == null) {
                    return Pair.of(false, "LLM语义判断返回非JSON内容");
                }
                return Pair.of(Boolean.TRUE.equals(jsonContent.getBoolean("references")),
                        jsonContent.getString("rationale"));
            } catch (Exception e) {
                Logger logger = LoggerFactory.getLogger(MeaningJudge.class);
                logger.warn("meaning judge failed, src:{}.{} -> tgt:{}.{}", srcTable, srcCol, tgtTable, tgtCol, e);
                return Pair.of(false, "LLM语义判断异常:" + e.getMessage());
            }
        };
    }

    private static JSONObject columnJson(String table, String col, String desc) {
        JSONObject colJson = new JSONObject();
        colJson.put("table", table);
        colJson.put("column", col);
        if (desc != null && !desc.isBlank()) {
            colJson.put("description", desc);
        }
        return colJson;
    }

    /**
     * 空实现——测试/开关关闭时占位，恒返回 false。
     */
    static MeaningJudge noop() {
        return (srcTable, srcCol, srcDesc, tgtTable, tgtCol, tgtDesc) -> Pair.of(false, "judgement disabled");
    }
}
