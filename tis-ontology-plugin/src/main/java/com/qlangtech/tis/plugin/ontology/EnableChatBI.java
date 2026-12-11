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
package com.qlangtech.tis.plugin.ontology;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.datax.IManipulateStatus;
import com.qlangtech.tis.datax.job.SSEEventWriter;
import com.qlangtech.tis.datax.job.SSERunnable;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.lang.PayloadLink;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityDesc;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ds.manipulate.ManipulateItemsProcessor;
import com.qlangtech.tis.plugin.ds.manipulate.ManipuldateUtils;
import com.qlangtech.tis.plugin.manipulate.ManipulatePluginCacheRegister;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIConstants;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBICancellationRegistry;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIResult;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIService;
import com.qlangtech.tis.plugin.ontology.chatbi.CancellationHandle;
import com.qlangtech.tis.plugin.ontology.chatbi.DefaultChatBIService;
import com.qlangtech.tis.plugin.ontology.chatbi.QueryResult;
import com.qlangtech.tis.plugin.ontology.chatbi.TraceStep;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.sync.OntologyNeo4jSyncService;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.trigger.util.JsonUtil;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.lang3.StringUtils;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import static com.qlangtech.tis.manage.common.UserProfile.KEY_FIELD_LLM_NAME;

/**
 * 开启智能问数，design/chat-bi/06-neo4j-ontology-sync.md
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/5/28
 * @see DefaultChatBIService
 */
public class EnableChatBI extends OntologyDomainManipulate implements ChatBIService, IManipulateStatus //
        , IdentityDesc<JSONObject>, IPluginStore.BeforePluginSaved, IPluginStore.AfterPluginSaved {

    public static final String KEY_ID_NAME = "chat_bi";
    private String ontologyDomain;
    private transient ChatBIService _chatBIService;

    public static EnableChatBI load(String ontologyDomain) {
        ManipulatePluginCacheRegister.TemplateManipulateStore<OntologyDomainManipulate> manipulateStore = getManipulateStore(ontologyDomain, false);
        return manipulateStore.getManipuldate(IdentityName.create(KEY_ID_NAME), EnableChatBI.class);
    }

    /**
     * 大模型接口
     */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 1, validate = {Validator.identity, Validator.require})
    public String llm;

    /**
     * 检索配置
     */
    @FormField(ordinal = 3, validate = {Validator.require})
    public com.qlangtech.tis.plugin.ontology.chatbi.config.RetrievalConfig retrievalConfig;

    /**
     * 重试配置
     */
    @FormField(ordinal = 4, validate = {Validator.require})
    public com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig retryConfig;

    /**
     * 校验配置
     */
    @FormField(ordinal = 5, validate = {Validator.require})
    public com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig validationConfig;

    /**
     * 执行配置
     */
    @FormField(ordinal = 6, validate = {Validator.require})
    public com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig executionConfig;

    /**
     * Trace 配置
     */
    @FormField(ordinal = 7, validate = {Validator.require})
    public com.qlangtech.tis.plugin.ontology.chatbi.config.TraceConfig traceConfig;

    /**
     * 执行模式（07a §3.2）：多态 Describable 嵌套子表单，Pipeline/ReAct/Auto 三候选
     * （dftVal 逐字匹配 displayName，默认 Auto）。
     */
    @FormField(ordinal = 8, validate = {Validator.require})
    public com.qlangtech.tis.plugin.ontology.chatbi.ExecutionModeConfig executionModeConfig;

    @Override
    public void afterSaved(IPluginContext pluginContext, Optional<Context> context) {
        _chatBIService = null;
    }

    /**
     * 获取当前域对应的 ChatBIService 实例（懒加载，每个 EnableChatBI 实例独立持有）。
     */
    private ChatBIService getChatBIService() {
        if (_chatBIService == null) {
            DefaultChatBIService svc = new DefaultChatBIService();
            svc.setLlmProvider(LLMProvider.load(
                    IPluginContext.namedContext(this.ontologyDomain).setLoginUser(() -> Config.ADMIN_NAME), this.llm));
            svc.setConfigs(
                    retryConfig != null ? retryConfig : createDefaultRetryConfig(),
                    validationConfig != null ? validationConfig : createDefaultValidationConfig(),
                    executionConfig != null ? executionConfig : createDefaultExecutionConfig(),
                    retrievalConfig != null ? retrievalConfig : createDefaultRetrievalConfig()
            );
            svc.setExecutionModeConfig(executionModeConfig != null
                    ? executionModeConfig : createDefaultExecutionModeConfig());
            _chatBIService = svc;
        }
        return _chatBIService;
    }

    @Override
    public ChatBIResult ask(String domain, String nlq, boolean forceQueryExecute, Consumer<TraceStep> stepCallback,
                            java.util.function.LongConsumer tokenCallback) {
        return getChatBIService().ask(domain, nlq, forceQueryExecute, stepCallback, tokenCallback);
    }

    @Override
    public void initialize() {
        OntologyNeo4jSyncService.getInstance();
    }

    @Override
    protected void afterManipuldateProcess(IPluginContext pluginContext, Optional<Context> context,
                                           ManipulateItemsProcessor itemsProcessor) {
        super.afterManipuldateProcess(pluginContext, context, itemsProcessor);
        if (itemsProcessor.isDeleteProcess()) {
            return;
        }

        // 初始化 Trace 清理服务
//        com.qlangtech.tis.plugin.ontology.chatbi.trace.TraceCleanupService.getInstance()
//                .setConfig(this.traceConfig != null ? this.traceConfig : createDefaultTraceConfig());

        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(itemsProcessor.getPluginMeta());
        //OntologySyncQueue.enqueue(() -> {
        IPluginContext.setPluginContext(pluginContext);
        OntologyNeo4jSyncService.getInstance().fullRebuild(meta.getDomain());
        //});
    }

    /**
     * 执行模式默认工厂（07a §3.2 硬规则 1）：M2 起默认 Auto——
     * 「重建路径默认值必须物化成完整子树」：返回字段全非 null 的 AutoModeConfig 实例
     * （agent 预算三参数全部物化）；服务引用由 DefaultChatBIService.setExecutionModeConfig 回填。
     */
    private com.qlangtech.tis.plugin.ontology.chatbi.config.AutoModeConfig createDefaultExecutionModeConfig() {
        com.qlangtech.tis.plugin.ontology.chatbi.config.AutoModeConfig config =
                new com.qlangtech.tis.plugin.ontology.chatbi.config.AutoModeConfig();
        config.maxAgentTurns = 6;
        config.maxSqlRuns = 5;
        config.observationMaxChars = 8000;
        return config;
    }

    private com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig createDefaultRetryConfig() {        com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig config =
                new com.qlangtech.tis.plugin.ontology.chatbi.config.RetryConfig();
        config.maxRetry = 2;
        config.explainTimeout = Duration.ofSeconds(5);
        return config;
    }

    private com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig createDefaultValidationConfig() {
        com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig config =
                new com.qlangtech.tis.plugin.ontology.chatbi.config.ValidationConfig();
        config.enableExplain = true;
        config.enableKeywordCheck = true;
        config.enableAstCheck = true;
        config.allowedFirstKeywords = ValidationConfig.dftAllowedFirstKeywords();
        config.forbiddenKeywords = ValidationConfig.dftForbiddenKeywords();
        config.safeFunctions = ValidationConfig.dftSafeFunctions();
        return config;
    }

    private com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig createDefaultExecutionConfig() {
        com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig config =
                new com.qlangtech.tis.plugin.ontology.chatbi.config.ExecutionConfig();
        config.executeQuery = true;
        config.maxResultRows = 200;
        config.queryTimeout = Duration.ofSeconds(30);
        return config;
    }

    private com.qlangtech.tis.plugin.ontology.chatbi.config.RetrievalConfig createDefaultRetrievalConfig() {
        com.qlangtech.tis.plugin.ontology.chatbi.config.RetrievalConfig config =
                new com.qlangtech.tis.plugin.ontology.chatbi.config.RetrievalConfig();
        config.topKSeeds = 5;
        config.maxHops = 2;
        config.tokenBudget = 3000;
        config.includeValueExamples = false;
        return config;
    }

    private com.qlangtech.tis.plugin.ontology.chatbi.config.TraceConfig createDefaultTraceConfig() {
        com.qlangtech.tis.plugin.ontology.chatbi.config.TraceConfig config =
                new com.qlangtech.tis.plugin.ontology.chatbi.config.TraceConfig();
        config.maxTracesPerDomain = 1000;
        config.retentionDays = 7;
        config.enableAutoCleanup = true;
        return config;
    }

    @Override
    public JSONObject describePlugin() {
        return Descriptor.getManipulateMeta(false, this);
    }

    @Override
    public ManipulateStateSummary manipulateStatusSummary() {
        final StringBuilder summary = new StringBuilder("已经开启ChatBI功能");
        return new ManipulateStateSummary(
                Collections.singletonList(IManipulateStatus.create("正常"))
                , summary.toString(), true);
    }

    @Override
    public List<PayloadLink> manipulateManagerPath() {
        return Collections.singletonList(
                new PayloadLink("进入 ChatBI", "/base/ontology/" + this.ontologyDomain + "/chat-bi"));
    }

    @Override
    public void beforeSaved(IPluginContext pluginContext, Optional<Context> context) {
        OntologyPluginMeta pluginMeta = OntologyPluginMeta.createPluginMeta();
        this.ontologyDomain = Objects.requireNonNull(pluginMeta, "pluginMeta can not be null").getDomain();
    }

    @TISExtension
    public static final class DftDesc extends OntologyDomainManipulate.BasicDesc implements DescriptorUseableShortComment {
        public DftDesc() {
            super();
            this.registerSelectOptions(KEY_FIELD_LLM_NAME, LLMProvider.getExistProviders());
        }

        /**
         * ChatBI 前端统一入口（plugin_action 通道，符合 OCP：业务执行点收敛在插件层，
         * core Action 不随功能扩展增删 emethod）。按 type 参数分派：
         * <ul>
         *   <li>{@code chatbi_query}（缺省 type）：SSE 流式执行查询，步骤
         *       {@code LLM_CHAT_BI_STEP_RECORD} + token {@code AI_AGNET_TOKEN} 实时推送，
         *       终事件 {@code AI_AGNET_DONE}；</li>
         *   <li>{@code cancel_chatbi_query}：优雅终止当前执行中的查询；</li>
         *   <li>{@code get_chatbi_history}：历史查询记录（去重，bizresult 返回）。</li>
         * </ul>
         * 先例：{@code BasicInfterExecuteDesc.httpProcess}（同款 type 分派 + SSE 三件套）。
         */
        @Override
        public void httpProcess(IControlMsgHandler paramGetter, IPluginContext pluginContext, Context context) throws Exception {
            final String domain = OntologyPluginMeta.createPluginMeta().getDomain();

            final String type = paramGetter.getString("type");
            if (ChatBIConstants.TYPE_CANCEL_CHATBI_QUERY.equals(type)) {
                doCancelQuery(pluginContext, context, domain);
                return;
            }
            if (ChatBIConstants.TYPE_GET_CHATBI_HISTORY.equals(type)) {
                doGetHistory(paramGetter, pluginContext, context, domain);
                return;
            }
            // 缺省（含 type=chatbi_query）：SSE 流式查询
            doQuery(paramGetter, context, domain);
        }

        /** type=cancel_chatbi_query：优雅终止（只设取消标志，进行中的 LLM 调用先返回） */
        private void doCancelQuery(IPluginContext pluginContext, Context context, String domain) {
            CancellationHandle handle = ChatBICancellationRegistry.get(domain);
            if (handle == null) {
                pluginContext.addErrorMessage(context, "当前没有正在执行的查询");
                return;
            }
            handle.cancel();
            pluginContext.addActionMessage(context, "终止请求已发出，等待当前执行停止");
        }

        /** type=get_chatbi_history：历史查询记录（去重），bizresult={queries:[],total:n} */
        private void doGetHistory(IControlMsgHandler paramGetter, IPluginContext pluginContext,
                                  Context context, String domain) {
            int limit;
            try {
                limit = Integer.parseInt(paramGetter.getString("limit", "20"));
            } catch (NumberFormatException e) {
                limit = 20;
            }
            if (limit < 1) {
                limit = 20;
            }
            if (limit > 100) {
                limit = 100;
            }

            File traceDir = ChatBIConstants.getOntologyDoaminTraceDir(domain);
            List<String> uniqueQueries = new ArrayList<>();
            Set<String> seen = new LinkedHashSet<>();

            if (traceDir.exists() && traceDir.isDirectory()) {
                File[] files = traceDir.listFiles((d, name) -> name.endsWith(".jsonl"));
                if (files != null && files.length > 0) {
                    // 按文件名倒序（时间倒序）
                    Arrays.sort(files, Comparator.comparing(File::getName).reversed());

                    for (File f : files) {
                        if (seen.size() >= limit) {
                            break;
                        }
                        try (BufferedReader br = new BufferedReader(new FileReader(f))) {
                            String headerLine = br.readLine();
                            if (headerLine != null) {
                                com.alibaba.fastjson.JSONObject header = com.alibaba.fastjson.JSON.parseObject(headerLine);
                                String nlq = header.getString("nlq");
                                if (StringUtils.isNotBlank(nlq) && !seen.contains(nlq)) {
                                    seen.add(nlq);
                                    uniqueQueries.add(nlq);
                                }
                            }
                        } catch (Exception e) {
                            // 跳过无法读取的文件
                        }
                    }
                }
            }

            com.alibaba.fastjson.JSONObject result = new com.alibaba.fastjson.JSONObject();
            result.put("queries", uniqueQueries);
            result.put("total", uniqueQueries.size());
            pluginContext.setBizResult(context, result);
        }

        /** 缺省：SSE 流式执行 ChatBI 查询（步骤/token 实时推送，AI_AGNET_DONE 终事件） */
        private void doQuery(IControlMsgHandler paramGetter, Context context, String domain) throws Exception {
            ChatBIService chatBI = EnableChatBI.load(domain);
            final String nlq = paramGetter.getString(ChatBIConstants.KEY_NLQ);
            SSEEventWriter sseWriter = paramGetter.getEventStreamWriter();

            final java.util.concurrent.atomic.AtomicLong totalTokensRef = new java.util.concurrent.atomic.AtomicLong(0);

            final java.util.function.Consumer<TraceStep> stepCallback = (TraceStep step) -> {
                com.alibaba.fastjson.JSONObject json = new com.alibaba.fastjson.JSONObject();
                json.put(ChatBIConstants.FIELD_STEP, step.step());
                json.put(ChatBIConstants.FIELD_OK, step.ok());
                json.put(ChatBIConstants.FIELD_MESSAGE, step.message());
                json.put(ChatBIConstants.FIELD_MILLIS, step.millis());
                if (step.data() != null) {
                    json.put(ChatBIConstants.FIELD_DATA, createUdfDescs(step.data()));
                }
                sseWriter.writeSSEEvent(SSERunnable.SSEEventType.LLM_CHAT_BI_STEP_RECORD, json);
            };
            final java.util.function.LongConsumer tokenCallback = (long cumulativeTokens) -> {
                // 每次 LLM 调用成功后推送累计 token 消耗（payload 契约同 chat.pipeline 前端先例：{count: 累计值}）
                totalTokensRef.set(cumulativeTokens);
                com.alibaba.fastjson.JSONObject tokenJson = new com.alibaba.fastjson.JSONObject();
                tokenJson.put("count", cumulativeTokens);
                sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_TOKEN, tokenJson);
            };

            ChatBIResult result = chatBI.ask(domain, nlq, false, stepCallback, tokenCallback);

            com.alibaba.fastjson.JSONObject resultJson = new com.alibaba.fastjson.JSONObject();
            resultJson.put(ChatBIConstants.FIELD_SUCCESS, result.isSuccess());
            resultJson.put(ChatBIConstants.FIELD_SQL, result.sql());
            resultJson.put(ChatBIConstants.FIELD_ERROR, result.error());
            // 07a §3.8：终事件新增 mode/escalated/turns 三键（向后兼容：前端对无 mode 的旧载荷按 pipeline 处理）
            resultJson.put(ChatBIConstants.KEY_MODE, result.mode());
            resultJson.put("escalated", result.escalated());
            resultJson.put("turns", result.turns());
            // 终止/Token 扩展键（前端旧版本忽略）
            resultJson.put("cancelled", result.getFailureKind() == ChatBIResult.FailureKind.CANCELLED);
            resultJson.put("totalTokens", totalTokensRef.get());
            QueryResult qr = result.data();
            if (qr != null) {
                resultJson.put(ChatBIConstants.FIELD_COLUMNS, qr.columns());
                resultJson.put(ChatBIConstants.FIELD_ROWS, qr.rows());
                resultJson.put(ChatBIConstants.FIELD_ROW_COUNT, qr.rowCount());
                resultJson.put(ChatBIConstants.FIELD_TRUNCATED, qr.truncated());
                resultJson.put(ChatBIConstants.FIELD_ACTUAL_ROWS, qr.actualRows());
            }
            sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_DONE, resultJson);
        }

        /**
         * trace step data 转 UDFDesc 字面列表（前端 udf-desc-literia 渲染）。
         * 与 OntologyAction#createUdfDescs 同构；plugin 层不可依赖 console，故本地复刻。
         */
        private static List<UDFDesc> createUdfDescs(com.alibaba.fastjson.JSONObject traceData) {
            List<UDFDesc> literia = new ArrayList<>();
            for (Map.Entry<String, Object> entry : traceData.entrySet()) {
                Object val = entry.getValue();
                UDFDesc desc;
                if (val instanceof com.alibaba.fastjson.JSONObject s) {
                    desc = new UDFDesc(entry.getKey(), JsonUtil.toString(s, false));
                } else if (val instanceof com.alibaba.fastjson.JSONArray s) {
                    desc = new UDFDesc(entry.getKey(), JsonUtil.toString(s, false));
                } else {
                    desc = new UDFDesc(entry.getKey(), String.valueOf(val));
                }
                literia.add(desc);
            }
            return literia;
        }

        @Override
        public boolean isManipulateStorable() {
            return true;
        }

        @Override
        public EndType getEndType() {
            return EndType.ChatBI;
        }

        @Override
        protected boolean validateAll(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            ManipulateItemsProcessor itemProcess //
                    = ManipuldateUtils.instance((IPluginContext) msgHandler, context, null, (m) -> {
            });
            OntologyPluginMeta pluginMeta = OntologyPluginMeta.createPluginMeta(itemProcess.getPluginMeta());
            List<OntologyObjectType> objectTypes = OntologyObjectType.loadAll(pluginMeta.getDomain());
            List<String> objTypes = objectTypes.stream() //
                    .filter((ot) -> !ot.getDataSourceBinding().hasBound()) //
                    .map((ot) -> "\"" + ot.getName() + "\"").toList();
            if (!objTypes.isEmpty()) {
                msgHandler.addErrorMessage(context, String.valueOf(Ontology.OntologyEnum.ObjectType) + ":" + String.join(",", objTypes) + "还未绑定数据源");
                return false;
            }
            return true;
        }

        @Override
        public String getDisplayName() {
            return "Enable ChatBI";
        }

        @Override
        public String shortComment() {
            return "开启自然语言统计问数功能";
        }
    }
}
