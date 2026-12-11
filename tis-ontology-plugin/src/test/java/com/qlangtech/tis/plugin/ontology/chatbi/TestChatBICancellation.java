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
package com.qlangtech.tis.plugin.ontology.chatbi;

import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.plugin.ontology.chatbi.config.AutoModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.PipelineModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ReactModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.EscalationChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.PipelineChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.ReactChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult;
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import org.junit.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongConsumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 优雅取消 + token 累计覆盖：
 * <ul>
 *   <li>React：轮次边界检查点——取消后下一轮停止，LLM 调用不再消耗；trace 含 cancelled step</li>
 *   <li>Pipeline：取消后不再执行 SQL（execute step 不出现）</li>
 *   <li>Auto：pipeline 侧取消不升级、不重复发 cancelled step</li>
 *   <li>注册表：并发互斥（putIfAbsent）+ 两参 remove 不误删新 handle</li>
 *   <li>token 累计：累计值序列与 LongConsumer 回调一致（SSE AI_AGNET_TOKEN 契约）</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class TestChatBICancellation {

    // ===================================================================
    //  fixture
    // ===================================================================

    private static RetrievalResult fixedRetrieval() {
        LinkerInfo linker = new LinkerInfo("toy_sales_toy_stores", "MANY_TO_ONE", "N:1",
                "toy_sales", "Store_ID", "toy_stores", "Store_ID");
        return new RetrievalResult("cancel-test-context",
                List.of("toy_sales", "toy_stores"), List.of(linker), List.of());
    }

    private static RetryConfig retryConfig() {
        RetryConfig config = new RetryConfig();
        config.maxRetry = 0;
        config.explainTimeout = Duration.ofSeconds(5);
        return config;
    }

    private static ValidationConfig validationConfig() {
        ValidationConfig config = new ValidationConfig();
        config.enableExplain = false;
        config.enableKeywordCheck = true;
        config.enableAstCheck = true;
        return config;
    }

    private static ExecutionConfig executionConfig() {
        ExecutionConfig config = new ExecutionConfig();
        config.executeQuery = true;
        config.maxResultRows = 200;
        config.queryTimeout = Duration.ofSeconds(30);
        return config;
    }

    /** 脚本化 services：LLM 输出按序弹出；可选在 N 次调用后取消 handle；token 固定值 */
    private static class ScriptedServices implements EscalationChatBIExecutor.CombinedChatBIServices {
        final Deque<String> llmOutputs = new ArrayDeque<>();
        final CancellationHandle handle;
        final AtomicInteger llmCalls = new AtomicInteger(0);
        /** 第几次 LLM 调用返回后执行 cancel（1-based，0 = 不自动取消） */
        final int cancelAfterCall;
        final List<Long> cumulativeCallback = new ArrayList<>();

        ScriptedServices(CancellationHandle handle, int cancelAfterCall) {
            this.handle = handle;
            this.cancelAfterCall = cancelAfterCall;
        }

        private LLMProvider.LLMResponse nextLlmResponse() {
            int call = llmCalls.incrementAndGet();
            String content = llmOutputs.isEmpty() ? "" : llmOutputs.poll();
            LLMProvider.LLMResponse resp = new LLMProvider.LLMResponse(null);
            resp.setSuccess(true);
            resp.setModel("stub-model");
            resp.setPromptTokens(100);
            resp.setCompletionTokens(50);
            resp.setContent(content);
            if (cancelAfterCall == call && handle != null) {
                handle.cancel();
            }
            return resp;
        }

        @Override
        public LLMProvider.LLMResponse invokeLLMAgent(String domain, UserPrompt userPrompt,
                                                      List<String> systemPrompt,
                                                      com.qlangtech.tis.aiagent.llm.ITISJsonSchema jsonSchema) {
            return nextLlmResponse();
        }

        @Override
        public LLMProvider.LLMResponse invokeLLM(String domain, UserPrompt userPrompt, List<String> systemPrompt) {
            return nextLlmResponse();
        }

        @Override
        public RetrievalResult appendRetrieve(String domain, ExecutionContext ctx, String query) {
            return DefaultChatBIService.mergeRetrieval(ctx.retrievalResult(),
                    new RetrievalResult("extra", List.of(), List.of(), List.of()));
        }

        @Override
        public ValidationResult validateSql(String domain, String sql, RetrievalResult context, boolean enableExplain) {
            return ValidationResult.ok();
        }

        @Override
        public QueryResult executeQuery(String domain, RetrievalResult retrievalContext, String sql) {
            return new QueryResult(List.of("Store_ID"), List.of(java.util.Map.of("Store_ID", 1)), 1);
        }
    }

    private ExecutionContext buildCtx(ExecutionModeConfig modeConfig, List<TraceStep> traceSink,
                                      CancellationHandle handle) {
        return new ExecutionContext("cancel-domain", "各门店销售额", false,
                fixedRetrieval(), null, retryConfig(), validationConfig(), executionConfig(),
                null, modeConfig, null, traceSink, "req-cancel", false, handle);
    }

    private static ReactModeConfig reactMode(ScriptedServices services) {
        ReactModeConfig mode = new ReactModeConfig();
        mode.maxAgentTurns = 10;
        mode.maxSqlRuns = 5;
        mode.observationMaxChars = 8000;
        mode.setChatBIService(services);
        return mode;
    }

    private static PipelineModeConfig pipelineMode(ScriptedServices services) {
        PipelineModeConfig mode = new PipelineModeConfig();
        mode.setChatBIService(services);
        return mode;
    }

    // ===================================================================
    //  取消检查点
    // ===================================================================

    /** React：首轮 LLM 返回后取消 → 下一轮次边界停止，LLM 调用总数 1 次 */
    @Test
    public void testReactCancelAtTurnBoundary() {
        CancellationHandle handle = new CancellationHandle();
        ScriptedServices services = new ScriptedServices(handle, 1);
        // 只有第 1 轮的输出；若未取消，第 2 轮会弹空串并继续烧轮次
        services.llmOutputs.add("{\"action\":\"retrieve\",\"thought\":\"t\",\"query\":\"q1\"}");

        List<TraceStep> sink = new ArrayList<>();
        ReactModeConfig mode = reactMode(services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink, handle), services, null);

        assertFalse(result.isSuccess());
        assertEquals("取消终态", ChatBIResult.FailureKind.CANCELLED, result.getFailureKind());
        assertEquals("优雅语义：进行中的调用先返回后，下一轮边界即停", 1, services.llmCalls.get());
        assertEquals("error 文本", "查询已被用户终止", result.error());
        assertEquals("react 模式标记", ChatBIResult.MODE_REACT, result.mode());

        // trace 含 cancelled step（前端橙色标签渲染依赖）
        TraceStep cancelled = sink.stream()
                .filter((s) -> ChatBIConstants.STEP_CANCELLED.equals(s.step())).findFirst().orElse(null);
        assertNotNull("trace 应含 cancelled step", cancelled);
        assertTrue("cancelled step 应为 ok（终止是预期行为，非错误）", cancelled.ok());
        assertEquals("cancelled step 带 mode", "react", cancelled.data().getString("mode"));
    }

    /** Pipeline：LLM 成功且校验通过后取消 → 不执行 SQL（execute step 不出现） */
    @Test
    public void testPipelineCancelBeforeExecute() {
        CancellationHandle handle = new CancellationHandle();
        ScriptedServices services = new ScriptedServices(handle, 1);
        services.llmOutputs.add("```sql\nSELECT Store_ID FROM toy_sales\n```");

        List<TraceStep> sink = new ArrayList<>();
        PipelineModeConfig mode = pipelineMode(services);
        ChatBIResult result = PipelineChatBIExecutor.INSTANCE.execute(
                buildCtx(mode, sink, handle), services);

        assertFalse(result.isSuccess());
        assertEquals(ChatBIResult.FailureKind.CANCELLED, result.getFailureKind());
        assertEquals("校验已通过，取消后 SQL 不再执行", 0,
                sink.stream().filter((s) -> ChatBIConstants.STEP_EXECUTE.equals(s.step())).count());
        assertNotNull(sink.stream()
                .filter((s) -> ChatBIConstants.STEP_CANCELLED.equals(s.step())).findFirst().orElse(null));
    }

    /** Pipeline：执行前取消（第 1 次调用后取消但校验已过 → 重试轮边界拦不住首轮已过的情况），
     *  覆盖重试循环边界检查点本身：maxRetry=2 且首轮校验失败时，第 2 轮顶部停止 */
    @Test
    public void testPipelineCancelAtRetryBoundary() {
        CancellationHandle handle = new CancellationHandle();
        ScriptedServices services = new ScriptedServices(handle, 1) {
            @Override
            public ValidationResult validateSql(String domain, String sql, RetrievalResult context, boolean enableExplain) {
                return new ValidationResult(false, "column not in subgraph: unknown_col", null, List.of("unknown_col"));
            }
        };
        // 第 1 轮产出非法 SQL（校验失败 → 重试），取消发生在第 1 次调用返回后
        services.llmOutputs.add("```sql\nSELECT unknown_col FROM toy_sales\n```");
        // 若取消检查点失效，第 2 轮会消费这条
        services.llmOutputs.add("```sql\nSELECT Store_ID FROM toy_sales\n```");

        RetryConfig retry = retryConfig();
        retry.maxRetry = 2;
        List<TraceStep> sink = new ArrayList<>();
        ExecutionContext ctx = new ExecutionContext("cancel-domain", "各门店销售额", false,
                fixedRetrieval(), null, retry, validationConfig(), executionConfig(),
                null, pipelineMode(services), null, sink, "req-cancel2", false, handle);
        ChatBIResult result = PipelineChatBIExecutor.INSTANCE.execute(ctx, services);

        assertEquals("重试轮边界停止", ChatBIResult.FailureKind.CANCELLED, result.getFailureKind());
        assertEquals("LLM 只调了 1 次", 1, services.llmCalls.get());
        assertTrue("失败的 SQL 校验 step 已发出", sink.stream()
                .anyMatch((s) -> ChatBIConstants.STEP_VALIDATE.equals(s.step())));
        assertNotNull(sink.stream()
                .filter((s) -> ChatBIConstants.STEP_CANCELLED.equals(s.step())).findFirst().orElse(null));
    }

    /** Auto：pipeline 侧取消 → 不升级、不重复发 cancelled step */
    @Test
    public void testAutoPipelineCancelledNeverEscalates() {
        CancellationHandle handle = new CancellationHandle();
        ScriptedServices services = new ScriptedServices(handle, 1);
        // pipeline 轮输出；agent 轮若被触发会消费这条——不应被消费
        services.llmOutputs.add("```sql\nSELECT Store_ID FROM toy_sales\n```");
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"x\",\"sql\":\"SELECT 1\"}");

        List<TraceStep> sink = new ArrayList<>();
        AutoModeConfig mode = new AutoModeConfig();
        mode.maxAgentTurns = 6;
        mode.maxSqlRuns = 5;
        mode.observationMaxChars = 8000;
        mode.setChatBIService(services);
        ChatBIResult result = mode.execute(buildCtx(mode, sink, handle));

        assertFalse(result.isSuccess());
        assertEquals(ChatBIResult.FailureKind.CANCELLED, result.getFailureKind());
        assertEquals("auto 模式标记", ChatBIResult.MODE_AUTO, result.mode());
        assertFalse("已终止的 run 不升级", result.escalated());
        assertEquals("cancelled step 只发一次（pipeline 侧发出，升级侧透传）", 1,
                sink.stream().filter((s) -> ChatBIConstants.STEP_CANCELLED.equals(s.step())).count());
        assertTrue("escalation step 不应出现",
                sink.stream().noneMatch((s) -> ChatBIConstants.STEP_ESCALATION.equals(s.step())));
        assertEquals("agent 未被触发，agent 轮输出未被消费", 1, services.llmOutputs.size());
    }

    /** shouldEscalate 白名单不含 CANCELLED（取消永不升级） */
    @Test
    public void testShouldEscalateExcludesCancelled() {
        assertFalse(EscalationChatBIExecutor.shouldEscalate(ChatBIResult.FailureKind.CANCELLED));
    }

    // ===================================================================
    //  注册表
    // ===================================================================

    @Test
    public void testRegistryConcurrentReject() {
        CancellationHandle first = ChatBICancellationRegistry.register("reg-domain-a");
        assertNotNull(first);
        assertNull("同 domain 第二个查询被拒绝", ChatBICancellationRegistry.register("reg-domain-a"));

        ChatBICancellationRegistry.unregister("reg-domain-a", first);
        CancellationHandle second = ChatBICancellationRegistry.register("reg-domain-a");
        assertNotNull("注销后可再次注册", second);
        ChatBICancellationRegistry.unregister("reg-domain-a", second);
    }

    @Test
    public void testRegistryTwoArgRemoveDoesNotEvictNewerHandle() throws Exception {
        CancellationHandle first = ChatBICancellationRegistry.register("reg-domain-b");
        // 模拟异常路径跳过正常 unregister，直接塞入新 handle（绕过 putIfAbsent 拒绝）
        CancellationHandle newer = new CancellationHandle();
        java.lang.reflect.Field field = ChatBICancellationRegistry.class.getDeclaredField("RUNNING");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.Map<String, CancellationHandle> running = (java.util.Map<String, CancellationHandle>) field.get(null);
        running.put("reg-domain-b", newer);

        ChatBICancellationRegistry.unregister("reg-domain-b", first);
        assertNotNull("两参 remove 不应误删新 handle", ChatBICancellationRegistry.get("reg-domain-b"));
        ChatBICancellationRegistry.unregister("reg-domain-b", newer);
        assertNull(ChatBICancellationRegistry.get("reg-domain-b"));
    }

    @Test
    public void testRegistryGetUnknownDomain() {
        assertNull(ChatBICancellationRegistry.get("reg-never-registered"));
    }

    // ===================================================================
    //  token 累计（SSE AI_AGNET_TOKEN 契约：回调收累计值）
    // ===================================================================

    /** React 两轮调用：累计 300 → LongConsumer 回调序列 [150, 300]；handle.totalTokens 同值 */
    @Test
    public void testTokenAccumulationWithListener() {
        CancellationHandle handle = new CancellationHandle();
        List<Long> observed = new ArrayList<>();
        LongConsumer listener = observed::add;

        // 直接走 CancellationHandle（emitStep 侧已覆盖；此处验证累计器本体契约）
        handle.setTokenListener(listener);

        ScriptedServices services = new ScriptedServices(handle, 0);
        services.llmOutputs.add("{\"action\":\"retrieve\",\"thought\":\"t\",\"query\":\"q1\"}");
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"t\",\"sql\":\"SELECT Store_ID FROM toy_sales\"}");

        List<TraceStep> sink = new ArrayList<>();
        ReactModeConfig mode = reactMode(services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink, handle), services, null);

        assertTrue(result.isSuccess());
        assertEquals("累计值序列（prompt 100 + completion 50 每轮）", List.of(150L, 300L), observed);
        assertEquals("handle 累计总量", 300L, handle.totalTokens());
    }

    /** token 回调无需 listener 也安全（MCP 通道 tokenCallback=null） */
    @Test
    public void testTokenAccumulationNullListener() {
        CancellationHandle handle = new CancellationHandle();
        ScriptedServices services = new ScriptedServices(handle, 0);
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"t\",\"sql\":\"SELECT Store_ID FROM toy_sales\"}");

        List<TraceStep> sink = new ArrayList<>();
        ReactModeConfig mode = reactMode(services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink, handle), services, null);

        assertTrue(result.isSuccess());
        assertEquals(150L, handle.totalTokens());
    }

    /** cancellation=null 的 ctx（离线测试/14 参兼容构造器路径）累积 no-op 且 isCancelled=false */
    @Test
    public void testNullCancellationCtxIsNoOp() {
        ScriptedServices services = new ScriptedServices(null, 0);
        services.llmOutputs.add("{\"action\":\"submit\",\"thought\":\"t\",\"sql\":\"SELECT Store_ID FROM toy_sales\"}");

        List<TraceStep> sink = new ArrayList<>();
        ReactModeConfig mode = reactMode(services);
        ChatBIResult result = ReactChatBIExecutor.INSTANCE.execute(buildCtx(mode, sink, null), services, null);

        assertTrue("无 handle 时正常执行", result.isSuccess());
    }
}
