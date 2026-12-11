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

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIConstants;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIResult;
import com.qlangtech.tis.plugin.ontology.chatbi.ExecutionContext;
import com.qlangtech.tis.plugin.ontology.chatbi.QueryResult;
import com.qlangtech.tis.plugin.ontology.chatbi.TraceStep;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ReactModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.prompt.PromptBuilder;
import com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult;
import com.qlangtech.tis.plugin.ontology.graphrag.GraphRAGService;
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalOptions;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 受限 ReAct 执行器（07a §3.5）：工具集 = retrieve / run_sql / submit，
 * JSON action 协议（{@link AgentActionProtocol}），硬封顶
 * maxAgentTurns / maxSqlRuns / observationMaxChars。
 *
 * <p>
 * 终止条件（全列表，07a §3.5.3）：submit 校验通过（唯一成功出口）｜
 * maxAgentTurns 耗尽｜maxSqlRuns 耗尽｜keyword 白名单失败（立即 fail，不进 observation）｜
 * 连续 2 轮协议违例｜LLM API 层失败。
 *
 * <p>
 * 安全边界：keyword 白名单失败**不进入 agent observation**——模型不能通过多轮对话
 * 「学会」绕过白名单的说法（07a §6.2 第 3 条在 agent 化后不松动）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class ReactChatBIExecutor {

    public static final ReactChatBIExecutor INSTANCE = new ReactChatBIExecutor();

    private ReactChatBIExecutor() {
    }

    public ChatBIResult execute(ExecutionContext ctx, ReactServices services, String bootstrapObservation) {
        // 工厂保证 modeConfig 一定是 ReactModeConfig（Auto 继承之），入口收敛转型一次
        ReactModeConfig cfg = (ReactModeConfig) ctx.modeConfig();
        final String domain = ctx.domain();

        String systemPrompt = AgentPrompts.buildAgentSystemPrompt(
                ctx.retrievalResult().promptContext(), ctx.nlq());
        // conversationTail：每轮重写 user prompt 尾部 observation（07a §3.5.4）
        String conversationTail = bootstrapObservation != null ? bootstrapObservation : "";

        int turn = 0;
        int sqlRuns = 0;
        int consecutiveViolations = 0;

        while (turn < cfg.getMaxAgentTurns()) {
            turn++;

            // 优雅取消检查点：agent 轮次边界（进行中的 LLM 调用不被打断，下一轮停止）
            if (ctx.isCancelled()) {
                ctx.emitCancelledStep();
                return ctx.cancelledResult(turn);
            }

            long t1 = System.currentTimeMillis();
            UserPrompt userPrompt = new UserPrompt("ChatBI-Agent: " + ctx.nlq(), conversationTail);
            LLMProvider.LLMResponse llmResponse = services.invokeLLMAgent(domain, userPrompt,
                    List.of(systemPrompt), AgentActionProtocol.buildActionSchema());
            long t2 = System.currentTimeMillis();

            if (!llmResponse.isSuccess()) {
                // LLM API 层失败：基础设施错误，终止（07a §3.5.3 终止条件）
                return fail(ctx, turn, sqlRuns,
                        "LLM invocation failed: " + llmResponse.getErrorMessage(),
                        ChatBIResult.FailureKind.LLM_API);
            }

            // token 消耗累计（成功响应才累计，触发 SSE AI_AGNET_TOKEN 推送）
            ctx.accumulateTokens(llmResponse);

            AgentActionProtocol.AgentAction action = AgentActionProtocol.parse(llmResponse.getContent());

            // agent_turn TraceStep（07a §3.7：mode/turn/thought/action/model/tokens/millis）
            JSONObject turnData = new JSONObject();
            turnData.put(ChatBIConstants.KEY_MODE, ctx.modeConfig().modeToken());
            turnData.put(ChatBIConstants.KEY_TURN, turn);
            turnData.put(ChatBIConstants.KEY_ACTION,
                    action == null ? "protocol_violation" : actionName(action));
            turnData.put("model", llmResponse.getModel());
            turnData.put("promptTokens", llmResponse.getPromptTokens());
            turnData.put("completionTokens", llmResponse.getCompletionTokens());
            turnData.put("raw", llmResponse.getContent());
            ctx.emitStep(new TraceStep(ChatBIConstants.STEP_AGENT_TURN, action != null,
                    action == null ? "protocol violation" : "action decided",
                    turnData, t2 - t1));

            if (action == null) {
                consecutiveViolations++;
                if (consecutiveViolations >= AgentActionProtocol.PROTOCOL_VIOLATION_LIMIT) {
                    return fail(ctx, turn, sqlRuns,
                            "agent protocol violation " + consecutiveViolations + " consecutive turns",
                            ChatBIResult.FailureKind.VALIDATION_EXHAUSTED);
                }
                // 兜底：尝试从代码块提取 SQL 当作 run_sql（07a §3.5.2）
                String fallbackSql = PromptBuilder.extractSqlFromCodeBlock(llmResponse.getContent());
                if (StringUtils.isNotBlank(fallbackSql)) {
                    action = new AgentActionProtocol.RunSqlAction(fallbackSql, "(fallback from code block)", false);
                    consecutiveViolations = 0;
                } else {
                    conversationTail = "上一轮输出不符合 JSON 动作协议，请严格按协议输出："
                            + "{\"action\":\"retrieve|run_sql|submit\",\"thought\":\"...\",...}";
                    continue;
                }
            } else {
                consecutiveViolations = 0;
            }

            // 工具执行（确定性）
            if (action instanceof AgentActionProtocol.RetrieveAction retrieve) {
                long t3 = System.currentTimeMillis();
                RetrievalResult merged = services.appendRetrieve(domain, ctx, retrieve.query());
                long t4 = System.currentTimeMillis();

                JSONObject toolData = new JSONObject();
                toolData.put(ChatBIConstants.KEY_MODE, ctx.modeConfig().modeToken());
                toolData.put(ChatBIConstants.KEY_TURN, turn);
                Set<String> linkers = merged.linkers().stream().map(LinkerInfo::linkerName).collect(Collectors.toSet());
                toolData.put("otsCount", merged.objectTypes().size());
                toolData.put("linkersCount", linkers.size());
                ctx.emitStep(new TraceStep(ChatBIConstants.STEP_TOOL_RETRIEVE, true,
                        "append retrieval: " + retrieve.query(), toolData, t4 - t3));

                conversationTail = truncate("追加检索完成，语义上下文已更新：\n" + merged.promptContext(),
                        cfg.getObservationMaxChars());

            } else if (action instanceof AgentActionProtocol.RunSqlAction runSql) {
                if (++sqlRuns > cfg.getMaxSqlRuns()) {
                    return fail(ctx, turn, sqlRuns,
                            "agent sql budget exhausted (" + cfg.getMaxSqlRuns() + ")",
                            ChatBIResult.FailureKind.VALIDATION_EXHAUSTED);
                }

                ValidationResult v = services.validateSql(domain, runSql.sql(), ctx.retrievalResult(), true);
                JSONObject validateData = new JSONObject();
                validateData.put(ChatBIConstants.KEY_MODE, ctx.modeConfig().modeToken());
                validateData.put(ChatBIConstants.KEY_TURN, turn);
                validateData.put("reason", v.reason());
                validateData.put("issues", String.join(",", v.issues()));
                ctx.emitStep(new TraceStep(ChatBIConstants.STEP_TOOL_VALIDATE, v.valid(),
                        v.reason(), validateData, 0));

                // keyword 白名单失败：立即 fail，不进 observation（安全边界）
                if (v.getFailureKind() == ChatBIResult.FailureKind.KEYWORD_VIOLATION) {
                    return fail(ctx, turn, sqlRuns,
                            v.reasonAndIssue(), ChatBIResult.FailureKind.KEYWORD_VIOLATION);
                }

                if (!v.valid()) {
                    // 校验失败：错误原文回给模型（observation）
                    conversationTail = truncate("SQL 校验失败，请修正：\n" + v.reasonAndIssue(),
                            cfg.getObservationMaxChars());
                    continue;
                }

                if (runSql.submit()) {
                    // submit 校验通过：唯一成功出口
                    QueryResult queryResult = null;
                    boolean executeQuery = ctx.executionConfig() == null || ctx.executionConfig().isExecuteQuery();
                    if (executeQuery) {
                        long t5 = System.currentTimeMillis();
                        queryResult = services.executeQuery(domain, ctx.retrievalResult(), runSql.sql());
                        long t6 = System.currentTimeMillis();
                        JSONObject execData = new JSONObject();
                        execData.put(ChatBIConstants.KEY_MODE, ctx.modeConfig().modeToken());
                        execData.put(ChatBIConstants.KEY_TURN, turn);
                        execData.put("rows", queryResult.rowCount());
                        ctx.emitStep(new TraceStep(ChatBIConstants.STEP_TOOL_EXECUTE, true,
                                "query executed", execData, t6 - t5));
                    }
                    return ChatBIResult.success(runSql.sql(), queryResult, ctx.traceSink(), ctx.reqId(),
                            ctx.modeConfig().modeToken(), ctx.escalated(), turn);
                }

                // run_sql 试探：结果行渲染（前 N 行 + 行数摘要，不整表灌入）
                long t5 = System.currentTimeMillis();
                QueryResult probe = services.executeQuery(domain, ctx.retrievalResult(), runSql.sql());
                long t6 = System.currentTimeMillis();
                JSONObject execData = new JSONObject();
                execData.put(ChatBIConstants.KEY_MODE, ctx.modeConfig().modeToken());
                execData.put(ChatBIConstants.KEY_TURN, turn);
                execData.put("rows", probe.rowCount());
                ctx.emitStep(new TraceStep(ChatBIConstants.STEP_TOOL_EXECUTE, true,
                        "probe query executed", execData, t6 - t5));

                conversationTail = truncate(renderRows(probe), cfg.getObservationMaxChars());

            } else {
                // 不可达（sealed 接口只有两个实现）
                throw new IllegalStateException("unknown agent action type: " + action.getClass());
            }
        }

        return fail(ctx, turn, sqlRuns,
                "agent turn budget exhausted (" + cfg.getMaxAgentTurns() + ")",
                ChatBIResult.FailureKind.VALIDATION_EXHAUSTED);
    }

    private String actionName(AgentActionProtocol.AgentAction action) {
        if (action instanceof AgentActionProtocol.RetrieveAction) {
            return AgentActionProtocol.ACTION_RETRIEVE;
        }
        AgentActionProtocol.RunSqlAction runSql = (AgentActionProtocol.RunSqlAction) action;
        return runSql.submit() ? AgentActionProtocol.ACTION_SUBMIT : AgentActionProtocol.ACTION_RUN_SQL;
    }

    /** run_sql 结果行渲染：列名 + 前 N 行 + 行数摘要（07a §3.5.4） */
    private String renderRows(QueryResult qr) {
        int maxRows = 5;
        StringBuilder sb = new StringBuilder("试运行结果：共 ").append(qr.rowCount()).append(" 行");
        if (qr.truncated()) {
            sb.append("（已截断）");
        }
        sb.append("，列：").append(String.join(", ", qr.columns())).append("\n");
        List<java.util.Map<String, Object>> rows = qr.rows();
        for (int i = 0; i < Math.min(maxRows, rows.size()); i++) {
            sb.append(JSON_ROW).append(rows.get(i)).append('\n');
        }
        if (rows.size() > maxRows) {
            sb.append("... 其余 ").append(rows.size() - maxRows).append(" 行省略\n");
        }
        return sb.toString();
    }

    private static final String JSON_ROW = "row: ";

    private String truncate(String text, int maxChars) {
        if (text == null || text.length() <= maxChars) {
            return text;
        }
        return text.substring(0, maxChars) + "\n...(observation truncated)";
    }

    private ChatBIResult fail(ExecutionContext ctx, int turn, int sqlRuns,
                              String error, ChatBIResult.FailureKind failureKind) {
        return ChatBIResult.fail(error, ctx.traceSink(), ctx.reqId(), null,
                ctx.modeConfig().modeToken(), ctx.escalated(), turn, failureKind);
    }

    /**
     * ReAct 执行器对外部能力的依赖面（与 PipelineServices 同构 + agent 扩展）：
     * 宿主服务实现之，测试脚本化替换。
     */
    public interface ReactServices {

        /** agent 一轮 LLM 决策（结构化约束经 ITISJsonSchema 通道下发，07a 修订点） */
        LLMProvider.LLMResponse invokeLLMAgent(String domain, UserPrompt userPrompt,
                                               List<String> systemPrompt, com.qlangtech.tis.aiagent.llm.ITISJsonSchema jsonSchema);

        /** 追加检索：以 query 为新 nlq 再调 GraphRAG，两次子图合并去重后重建 promptContext（07a §3.5.1） */
        RetrievalResult appendRetrieve(String domain, ExecutionContext ctx, String query);

        ValidationResult validateSql(String domain, String sql, RetrievalResult context, boolean enableExplain);

        QueryResult executeQuery(String domain, RetrievalResult retrievalContext, String sql);
    }
}
