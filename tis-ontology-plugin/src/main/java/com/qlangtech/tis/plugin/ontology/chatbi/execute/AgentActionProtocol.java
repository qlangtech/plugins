/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a copy of the
 * License at
 * <p>
 http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology.chatbi.execute;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.llm.TISJsonSchema;

/**
 * agent JSON action 协议（07a §3.5.2 / 决策 D2）：每轮让模型输出结构化 JSON
 * （{@code {action, thought, ...args}}），用 TISJsonSchema 强约束，不搞文本 ReAct 正则解析。
 *
 * <p>
 * 协议违例容错（07a §3.5.2）：先走 {@code PromptBuilder.extractSqlFromCodeBlock}
 * 兜底提取 SQL 当作 run_sql；仍失败记一轮 {@code agent_turn(ok=false)}，
 * 连续 2 轮协议违例 → 终止并 fail。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class AgentActionProtocol {

    public static final String ACTION_RETRIEVE = "retrieve";
    public static final String ACTION_RUN_SQL = "run_sql";
    public static final String ACTION_SUBMIT = "submit";

    /** 协议违例终止阈值（07a §3.5.2：连续 2 轮） */
    public static final int PROTOCOL_VIOLATION_LIMIT = 2;

    /**
     * 构建 action 协议 schema（{action(enum), thought, query?, sql?}），
     * 经 {@code LLMProvider.chat(..., ITISJsonSchema)} 下发给支持结构化输出的 provider。
     *
     * <p>
     * 实现说明：设计稿 §3.5.2 的 oneOf 三分支形态依赖 provider 对 oneOf 的真实遵从度
     * （07a R1），此处先用平铺 enum + 可选参数的保守形态——action 取值 enum 约束三个动作，
     * retrieve 用 query、run_sql/submit 用 sql，语义与 oneOf 分支等价且对弱 provider 更稳。
     */
    public static TISJsonSchema buildActionSchema() {
        TISJsonSchema.Builder builder = TISJsonSchema.Builder.create("chatbi_agent_action", java.util.Optional.empty());
        builder.addProperty("action", TISJsonSchema.FieldType.String, "本轮动作：retrieve(追加检索)/run_sql(试运行)/submit(提交)", true)
                .setValEnums(ACTION_RETRIEVE, ACTION_RUN_SQL, ACTION_SUBMIT);
        builder.addProperty("thought", TISJsonSchema.FieldType.String, "一句话说明为什么这么做", true);
        builder.addProperty("query", TISJsonSchema.FieldType.String, "retrieve 动作的新检索问句（其他动作为空）", false);
        builder.addProperty("sql", TISJsonSchema.FieldType.String, "run_sql/submit 动作的 SQL（retrieve 为空）", false);
        return builder.build();
    }

    /**
     * 解析模型输出为结构化 action。
     *
     * @return null 表示协议违例（调用方走兜底/违例计数）
     */
    public static AgentAction parse(String llmOutput) {
        if (llmOutput == null || llmOutput.isBlank()) {
            return null;
        }
        String trimmed = llmOutput.trim();
        // 容忍 markdown 代码块包裹的 JSON
        if (trimmed.startsWith("```")) {
            int start = trimmed.indexOf('\n');
            int end = trimmed.lastIndexOf("```");
            if (start > 0 && end > start) {
                trimmed = trimmed.substring(start + 1, end).trim();
            }
        }
        JSONObject json;
        try {
            json = JSONObject.parseObject(trimmed);
        } catch (Exception e) {
            return null;
        }
        if (json == null) {
            return null;
        }
        String action = json.getString("action");
        String thought = json.getString("thought");
        if (thought == null) {
            thought = "";
        }
        switch (action == null ? "" : action) {
            case ACTION_RETRIEVE -> {
                String query = json.getString("query");
                return (query == null || query.isBlank()) ? null : new RetrieveAction(query, thought);
            }
            case ACTION_RUN_SQL -> {
                String sql = json.getString("sql");
                return (sql == null || sql.isBlank()) ? null : new RunSqlAction(sql, thought, false);
            }
            case ACTION_SUBMIT -> {
                String sql = json.getString("sql");
                return (sql == null || sql.isBlank()) ? null : new RunSqlAction(sql, thought, true);
            }
            default -> {
                return null;
            }
        }
    }

    // ===================================================================
    //  action 载体（record：不可变纯数据）
    // ===================================================================

    public sealed interface AgentAction permits RetrieveAction, RunSqlAction {
        String thought();
    }

    /** retrieve：追加检索（query = 新检索问句） */
    public record RetrieveAction(String query, String thought) implements AgentAction {
    }

    /**
     * run_sql / submit：共用确定性检查（validateSql 三步），只有 submit 终止 episode。
     * run_sql 是试探（看行数/数据形态），其结果行不进入最终 ChatBIResult。
     */
    public record RunSqlAction(String sql, String thought, boolean submit) implements AgentAction {
    }
}
