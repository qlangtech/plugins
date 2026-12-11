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
package com.qlangtech.tis.plugin.ontology.chatbi;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.datax.TimeFormat;
import com.qlangtech.tis.plugin.ds.DataSourceFactory;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.EscalationChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.PipelineChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.ReactChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.graphrag.DefaultGraphRAGService;
import com.qlangtech.tis.plugin.ontology.graphrag.GraphRAGService;
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import org.apache.commons.compress.utils.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * ChatBI 服务编排者（07a §3.10 重构后形态）。
 * <p>
 * 职责收敛为：reqId 生成 → Step1 检索（含空结果短路 fail）→ 组装 {@link ExecutionContext}
 * → {@code executionModeConfig.execute(ctx)} 多态分派（无 mode switch）。
 * 原 Step2~6（prompt 组装 → 重试循环 → 执行）已迁入
 * {@link PipelineChatBIExecutor}（行为逐字节不变，M1 验收标准是 trace 黄金文件等价）。
 * <p>
 * 每个 ontology 域对应一个独立实例，由 {@link com.qlangtech.tis.plugin.ontology.EnableChatBI} 持有并懒加载。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/6/2
 */
public class DefaultChatBIService implements ChatBIService,
        PipelineChatBIExecutor.PipelineServices, ReactChatBIExecutor.ReactServices,
        EscalationChatBIExecutor.CombinedChatBIServices {

    private static final Logger logger = LoggerFactory.getLogger(DefaultChatBIService.class);

    private final GraphRAGService graphRAGService = DefaultGraphRAGService.getInstance();
    private final com.qlangtech.tis.plugin.ontology.chatbi.validation.KeywordWhitelistValidator keywordValidator
            = new com.qlangtech.tis.plugin.ontology.chatbi.validation.KeywordWhitelistValidator();
    private final com.qlangtech.tis.plugin.ontology.chatbi.validation.AstValidator astValidator
            = new com.qlangtech.tis.plugin.ontology.chatbi.validation.AstValidator();

    private LLMProvider llmProvider;

    // 配置对象（从 EnableChatBI 注入）
    private com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig retryConfig;
    private com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig validationConfig;
    private com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig executionConfig;
    private com.qlangtech.tis.plugin.ontology.chatbi.config.RetrievalConfig retrievalConfig;

    /**
     * 执行模式配置（07a §3.2，必填；EnableChatBI 组装时注入并回填服务引用）
     */
    private ExecutionModeConfig executionModeConfig;

    public DefaultChatBIService() {
    }

    public void setLlmProvider(LLMProvider llmProvider) {
        this.llmProvider = Objects.requireNonNull(llmProvider, "param llmProvider can not be null");
    }

    public void setConfigs(com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig retryConfig,
                           com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig validationConfig,
                           com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig executionConfig,
                           com.qlangtech.tis.plugin.ontology.chatbi.config.RetrievalConfig retrievalConfig) {
        this.retryConfig = Objects.requireNonNull(retryConfig, "retryConfig can not be null");
        this.validationConfig = Objects.requireNonNull(validationConfig, "validationConfig can not be null");
        this.executionConfig = Objects.requireNonNull(executionConfig, "executionConfig can not be null");
        this.retrievalConfig = Objects.requireNonNull(retrievalConfig, "retrievalConfig can not be null");
    }

    /**
     * 注入执行模式配置（07a §3.2）：EnableChatBI 组装 default 工厂产物后回填；
     * 测试可直接注入脚本化实例。
     */
    public void setExecutionModeConfig(ExecutionModeConfig executionModeConfig) {
        this.executionModeConfig = Objects.requireNonNull(executionModeConfig, "executionModeConfig can not be null");
        // 装配期回填宿主服务引用（config 子类一行委托执行器；React/Auto/Pipeline 各自的
        // setChatBIService 接收合取接口实现方 this）
        if (executionModeConfig instanceof com.qlangtech.tis.plugin.ontology.chatbi.config.PipelineModeConfig pipelineMode) {
            pipelineMode.setChatBIService(this);
        } else if (executionModeConfig instanceof com.qlangtech.tis.plugin.ontology.chatbi.config.ReactModeConfig reactMode) {
            reactMode.setChatBIService(this);
        }
    }

    @Override
    public ChatBIResult ask(String domain, String nlq, boolean forceQueryExecute, java.util.function.Consumer<TraceStep> stepCallback,
                            java.util.function.LongConsumer tokenCallback) {

        if (forceQueryExecute && !this.executionConfig.isExecuteQuery()) {
            throw new IllegalStateException("ExecuteQuery is not enable, please switch it on. in ontology domain:" + domain);
        }

        // 取消注册：putIfAbsent——同 domain 已有查询在跑时拒绝并发第二个查询（快速失败）
        CancellationHandle handle = ChatBICancellationRegistry.register(domain);
        if (handle == null) {
            List<TraceStep> trace = new ArrayList<>();
            return ChatBIResult.fail("该本体 [" + domain + "] 已有查询正在执行中，请稍后再试", trace, reqIdOf(domain), null,
                    ChatBIResult.MODE_PIPELINE, false, 0, ChatBIResult.FailureKind.INTERNAL_ERROR);
        }
        handle.setTokenListener(tokenCallback);

        // 请求 ID：yyyyMMddHHmmss-{uuid32}，贯穿整个流水线，用作 trace 文件名
        String createTime = TimeFormat.yyyyMMddHHmmss.format(new Date());
        String reqId = createTime + "-" + UUID.randomUUID().toString().replace("-", "");

        List<TraceStep> trace = new ArrayList<>();

        try {
            // Step 1: 检索（编排者统一执行，两种模式共享同一次检索结果——升级路径不重复检索的钱）
            long t1 = System.currentTimeMillis();
            com.qlangtech.tis.plugin.ontology.graphrag.RetrievalOptions retrievalOptions =
                    retrievalConfig != null ? retrievalConfig.toRetrievalOptions()
                            : com.qlangtech.tis.plugin.ontology.graphrag.RetrievalOptions.defaults();
            final RetrievalResult retrievalResult = graphRAGService.retrieve(domain, nlq, retrievalOptions);
            long t2 = System.currentTimeMillis();
            Set<String> linkers = retrievalResult.linkers().stream().map(LinkerInfo::linkerName).collect(Collectors.toSet());
            TraceStep retrieveStep = TraceStep.retrieve(retrievalResult.objectTypes().size(), linkers.size(), t2 - t1);
            JSONObject data = Objects.requireNonNull(retrieveStep.data(), "data can not be null");
            data.put("ots", String.join(",", retrievalResult.objectTypes()));
            data.put("linkers", String.join(",", linkers));
            data.put("glossaries", String.join(",", retrievalResult.glossaryTerms()));
            trace.add(retrieveStep);
            stepCallback.accept(retrieveStep);

            if (retrievalResult.objectTypes().isEmpty()) {
                String error = "No relevant ontology found for query: " + nlq;
                TraceStep errStep = TraceStep.error(ChatBIConstants.STEP_RETRIEVE, error, null);
                trace.add(errStep);
                stepCallback.accept(errStep);
                com.qlangtech.tis.plugin.ontology.chatbi.trace.TraceWriter.writeTrace(domain, nlq, trace, reqId);
                // RETRIEVE_EMPTY：无 grounding，升级也无原料（07a §3.6.1 不升级）
                return ChatBIResult.fail(error, trace, reqId, null,
                        ChatBIResult.MODE_PIPELINE, false, 0, ChatBIResult.FailureKind.RETRIEVE_EMPTY);
            }

            // 组装请求上下文 + 多态分派（无 mode switch，07a D7）
            ExecutionContext ctx = new ExecutionContext(domain, nlq, forceQueryExecute,
                    retrievalResult, this.llmProvider, this.retryConfig, this.validationConfig,
                    this.executionConfig, this.retrievalConfig, this.executionModeConfig,
                    stepCallback, trace, reqId, false, handle);

            ChatBIResult result = Objects.requireNonNull(this.executionModeConfig,
                            "executionModeConfig can not be null, shall be wired by EnableChatBI.getChatBIService()")
                    .execute(ctx);

            // 写入 trace（执行器不感知 jsonl 落盘细节，编排者统一收口）
            com.qlangtech.tis.plugin.ontology.chatbi.trace.TraceWriter.writeTrace(domain, nlq, trace, reqId);
            return result;

        } catch (Exception e) {
            logger.error("ChatBI ask failed", e);
            TraceStep exceptionStep = TraceStep.error(ChatBIConstants.STEP_EXCEPTION, e.getMessage(), e);
            trace.add(exceptionStep);
            stepCallback.accept(exceptionStep);
            com.qlangtech.tis.plugin.ontology.chatbi.trace.TraceWriter.writeTrace(domain, nlq, trace, reqId);
            return ChatBIResult.fail("Internal error: " + e.getMessage(), trace, reqId, null,
                    ChatBIResult.MODE_PIPELINE, false, 0, ChatBIResult.FailureKind.INTERNAL_ERROR);
        } finally {
            // 两参 remove：不会误删同 domain 上新查询注册的 handle
            ChatBICancellationRegistry.unregister(domain, handle);
        }
    }

    private static String reqIdOf(String domain) {
        String createTime = TimeFormat.yyyyMMddHHmmss.format(new Date());
        return createTime + "-" + UUID.randomUUID().toString().replace("-", "");
    }

    // ===================================================================
    //  PipelineChatBIExecutor.PipelineServices 实现（原私有方法平移，行为不变）
    // ===================================================================

    @Override
    public LLMProvider.LLMResponse invokeLLM(String domain, UserPrompt userPrompt, List<String> systemPrompt) {
        if (this.llmProvider == null) {
            throw new IllegalStateException("llmProvider can not be null");
        }
        return this.llmProvider.chat(IAgentContext.createNull(), userPrompt, systemPrompt);
    }

    /**
     * agent 一轮 LLM 决策（07a 修订点）：结构化约束经 {@code chat(..., ITISJsonSchema)}
     * 现有通道下发（LLMProvider 无三参 String 签名）。
     */
    @Override
    public LLMProvider.LLMResponse invokeLLMAgent(String domain, UserPrompt userPrompt, List<String> systemPrompt,
                                                  com.qlangtech.tis.aiagent.llm.ITISJsonSchema jsonSchema) {
        if (this.llmProvider == null) {
            throw new IllegalStateException("llmProvider can not be null");
        }
        return this.llmProvider.chat(IAgentContext.createNull(), userPrompt, systemPrompt, true, jsonSchema);
    }

    /**
     * agent 追加检索（07a §3.5.1）：以 query 为新 nlq 再调 GraphRAG，
     * 两次子图合并去重后重建 promptContext（检索工具内部无 LLM）。
     */
    @Override
    public RetrievalResult appendRetrieve(String domain, ExecutionContext ctx, String query) {
        com.qlangtech.tis.plugin.ontology.graphrag.RetrievalOptions opts =
                ctx.retrievalConfig() != null ? ctx.retrievalConfig().toRetrievalOptions()
                        : com.qlangtech.tis.plugin.ontology.graphrag.RetrievalOptions.defaults();
        RetrievalResult additional = graphRAGService.retrieve(domain, query, opts);
        return mergeRetrieval(ctx.retrievalResult(), additional);
    }

    /**
     * 两次子图合并去重（07a §3.5.1）：objectTypes/linkers/glossaryTerms 去重合并，
     * promptContext 直接拼接（token 预算由观察窗口截断兜底）。
     */
    static RetrievalResult mergeRetrieval(RetrievalResult base, RetrievalResult additional) {
        java.util.LinkedHashSet<String> ots = new java.util.LinkedHashSet<>(base.objectTypes());
        ots.addAll(additional.objectTypes());
        java.util.LinkedHashMap<String, LinkerInfo> linkers = new java.util.LinkedHashMap<>();
        for (LinkerInfo l : base.linkers()) {
            linkers.put(l.linkerName(), l);
        }
        for (LinkerInfo l : additional.linkers()) {
            linkers.putIfAbsent(l.linkerName(), l);
        }
        java.util.LinkedHashSet<String> glossaries = new java.util.LinkedHashSet<>(base.glossaryTerms());
        glossaries.addAll(additional.glossaryTerms());
        String mergedContext = (base.promptContext() + "\n" + additional.promptContext()).trim();
        return new RetrievalResult(mergedContext, List.copyOf(ots), List.copyOf(linkers.values()), List.copyOf(glossaries));
    }

    @Override
    public com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult validateSql(
            String domain, String sql, RetrievalResult context, boolean enableExplain) {
        // 第 0 步：关键字白名单（失败不重试）
        com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult keywordResult = validationConfig != null ?
                keywordValidator.validate(sql, context, validationConfig) :
                keywordValidator.validate(sql, context);
        if (!keywordResult.valid()) {
            return keywordResult;
        }

        // 第 1 步：AST 校验
        if (validationConfig == null || validationConfig.isEnableAstCheck()) {
            com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult astResult = astValidator.validate(sql, context);
            if (!astResult.valid()) {
                return astResult;
            }
        }

        // 第 2 步：EXPLAIN 校验（可选）
        if (enableExplain) {
            int explainTimeout = retryConfig != null ? retryConfig.getExplainTimeout() : 5;
            com.qlangtech.tis.plugin.ontology.chatbi.validation.ExplainValidator explainValidator =
                    new com.qlangtech.tis.plugin.ontology.chatbi.validation.ExplainValidator(domain, explainTimeout);
            com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult explainResult = explainValidator.validate(sql, context);
            if (!explainResult.valid()) {
                return explainResult;
            }
        }

        return com.qlangtech.tis.plugin.ontology.chatbi.validation.ValidationResult.ok();
    }

    @Override
    public QueryResult executeQuery(String domain, RetrievalResult retrievalResult, String sql) {
        DataSourceFactory dataSource = null;
        for (String objType : retrievalResult.objectTypes()) {
            OntologyObjectType objectType = Ontology.loadObjectTypeDetail(domain, objType);
            dataSource = objectType.getDataSourceBinding().getDataSource();
            break;
        }
        final QueryResult[] queryResult = new QueryResult[1];
        final int maxResultRows = executionConfig != null ? executionConfig.getMaxResultRows() : 200;
        Objects.requireNonNull(dataSource, "dataSource can not be null")
                .visitFirstConnection((conn) -> {
                    try {
                        //  通过以下方法创建QueryResult
                        List<Map<String, Object>> rows = Lists.newArrayList();
                        List<String> columns = Lists.newArrayList();
                        final boolean[] columnsInitialized = {false};
                        final int[] actualRowsRef = {0};
                        final boolean[] truncatedRef = {false};
                        conn.query(sql, result -> {
                            // 首次回调时初始化列名
                            if (!columnsInitialized[0]) {
                                java.sql.ResultSetMetaData meta = result.getMetaData();
                                int colCount = meta.getColumnCount();
                                for (int i = 1; i <= colCount; i++) {
                                    columns.add(meta.getColumnLabel(i));
                                }
                                columnsInitialized[0] = true;
                            }
                            actualRowsRef[0]++;
                            // 超过 maxResultRows 时标记截断并停止迭代
                            if (rows.size() >= maxResultRows) {
                                truncatedRef[0] = true;
                                return false;
                            }
                            // 构建当前行的 Map
                            Map<String, Object> row = new java.util.LinkedHashMap<>();
                            for (int i = 0; i < columns.size(); i++) {
                                row.put(columns.get(i), result.getObject(i + 1));
                            }
                            rows.add(row);
                            return true;
                        });
                        queryResult[0] = new QueryResult(columns, rows, rows.size(), truncatedRef[0], actualRowsRef[0]);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        return queryResult[0];
    }
}
