/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a copy of the
 * License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology.chatbi.execute;

import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIResult;

/**
 * agent system prompt 模板 + 升级引导 prompt（07a §3.6.2 / §3.5.4）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class AgentPrompts {

    private AgentPrompts() {
    }

    /**
     * agent system prompt：本体子图 context + 工具说明 + 约束（07a §3.5.4：
     * system prompt 固定不变，每轮只重写 user prompt 尾部 observation）。
     */
    public static String buildAgentSystemPrompt(String graphragContext, String nlq) {
        return """
                你是一个数据分析助手（ChatBI Agent），基于给定的本体语义层把自然语言问题转换为 SQL 并交付。

                ## 本体语义上下文
                %s

                ## 工作方式
                你处于多轮工具循环中，每轮输出一个 JSON 动作：
                - {"action":"retrieve","thought":"...","query":"新的检索问句"} —— 觉得上下文不够时追加检索（不会消耗 SQL 预算）
                - {"action":"run_sql","thought":"...","sql":"..."} —— 试运行 SQL 观察行数/数据形态（其结果不会作为最终答案）
                - {"action":"submit","thought":"...","sql":"..."} —— 提交最终 SQL（校验通过后结束）

                ## 约束
                1. 只能使用本体上下文中出现的表名/列名，禁止 SELECT *；
                2. 只允许单条 SELECT 语句（禁止 DML/DDL）；
                3. 每次 run_sql/submit 都会经过白名单校验，违反安全约束的 SQL 会被直接拒绝且原因不会告诉你；
                4. 轮次与 SQL 执行次数有硬上限，合理规划探索路径，尽早 submit。

                ## 用户问题
                %s
                """.formatted(graphragContext, nlq);
    }

    /**
     * 升级引导 prompt（07a §3.6.2）：pipeline 的失败产物是 agent 的初始信息增量。
     *
     * @param failedSql   pipeline 尝试过的失败 SQL（可为 null）
     * @param failReason  校验失败原因原文（VALIDATION_EXHAUSTED 有值；EXTRACT_EXHAUSTED 无
     *                    ValidationResult 文本，走「SQL 提取失败」独立措辞）
     */
    public static String buildEscalationUserPrompt(String nlq, String graphragContext,
                                                   String failedSql, String failReason,
                                                   ChatBIResult.FailureKind failureKind) {
        StringBuilder sb = new StringBuilder();
        sb.append("首轮流水线已尝试直接生成 SQL 但未通过校验，现在交由你多轮推理完成。\n\n");
        sb.append("## 用户问题\n").append(nlq).append("\n\n");
        sb.append("## 本体语义上下文\n").append(graphragContext).append("\n\n");
        if (failureKind == ChatBIResult.FailureKind.EXTRACT_EXHAUSTED || failedSql == null) {
            sb.append("## 首轮尝试结果\n此前生成的 SQL 无法从模型输出中提取（输出格式问题），")
                    .append("请严格按 JSON 动作协议输出。\n\n");
        } else {
            sb.append("## 首轮尝试的 SQL（未通过校验）\n```sql\n").append(failedSql).append("\n```\n\n");
            sb.append("## 校验失败原因\n").append(failReason).append("\n\n");
        }
        sb.append("""
                你可以检索更多上下文（retrieve）、试运行 SQL 观察（run_sql），或提交修正后的 SQL（submit）。
                请输出第一个 JSON 动作。""");
        return sb.toString();
    }
}
