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
package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.aiagent.llm.ITISJsonSchema;
import com.qlangtech.tis.aiagent.llm.LLMOptionParams;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.aiagent.llm.LLMTool;
import com.qlangtech.tis.aiagent.llm.ToolCallResult;
import com.qlangtech.tis.aiagent.llm.UserPrompt;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyAction;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ActionSpec;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ComponentSelection;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.DraftArtifact;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GeneratedAction;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationResult;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * step-12: Workshop AI 生成服务 —— 本步只实现选型阶段（Phase 1-2）：
 * system prompt + tools → 多轮 tool 循环 → {@link ComponentSelection}。
 * 这是 Phase 0（{@link LLMProvider#chatWithTools}）通用能力在业务侧的第一次落地。
 *
 * <p>循环协议（OpenAI 兼容 function calling）：
 * <ol>
 *   <li>初始消息历史 = system（{@link PromptBuilder#buildSelectionPrompt} 产物）
 *       + user（需求描述）；走 messageHistory 通道后 systemPrompt 参数不再下发，
 *       system 消息必须显式在历史里</li>
 *   <li>每轮下发 {@link ToolHandler#toolDefinitions()}，模型回 tool_calls →
 *       逐个执行（{@link ToolHandler#executeTool}）并以
 *       {@code assistant(tool_calls) + tool(结果)} 追加进历史继续下一轮</li>
 *   <li>{@code !hasToolCalls()} 即收敛，解析最终回答 JSON 并过白名单校验
 *       （{@link SelectionJsonParser}）</li>
 *   <li>超过 {@value #MAX_TOOL_ROUNDS} 轮仍未收敛 → {@link GenerationException}</li>
 * </ol>
 *
 * <p>LLMProvider 无状态、构造注入（ChatBI 模式，参照 DefaultChatBIService 的
 * provider 注入）；IAgentContext 沿用业务侧惯例 {@code IAgentContext.createNull()}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class WorkshopAIGenerator {

    /**
     * 测试钩子：嵌套 Descriptor 的泛型断言（外层类固定为 WorkshopModule）使测试
     * 无法子类化本类，打桩 generator 以 ThreadLocal 钩子注入（try/finally 清理，
     * 不泄漏到生产路径——生产路径 TEST_GENERATOR_HOOK 恒为 null 走真实装配）。
     */
    public static final ThreadLocal<WorkshopAIGenerator> TEST_GENERATOR_HOOK = new ThreadLocal<>();
    private static final Logger logger = LoggerFactory.getLogger(WorkshopAIGenerator.class);

    /** 选型 tool 循环轮次上限：两 tool 最多 8 轮，防模型打转 */
    private static final int MAX_TOOL_ROUNDS = 8;

    /** 单实例修复环重试上限（首答 + 最多 3 次回喂修复） */
    private static final int MAX_FIX_ROUNDS = 3;

    private final LLMProvider llmProvider;
    private final PromptBuilder promptBuilder;
    private final ToolHandler toolHandler;
    private final ComponentSchemaRegistry schemaRegistry;

    /** 单实例创建管线（step-13） */
    private final PluginInstanceBuilder instanceBuilder = new PluginInstanceBuilder();

    /** 校验器（step-14/15，无状态可共享） */
    private final ConfigValidator configValidator = new ConfigValidator();

    /** Action 步骤实例生成（step-16.5） */
    private final ActionInstanceBuilder actionInstanceBuilder;

    public WorkshopAIGenerator(LLMProvider llmProvider,
                               PromptBuilder promptBuilder,
                               ToolHandler toolHandler,
                               ComponentSchemaRegistry schemaRegistry) {
        // llmProvider 允许 null：仅当经由端点测试钩子注入打桩 generator 时发生（打桩
        // generate 不消费 provider；生产路径端点层已保证非 null）
        this.llmProvider = llmProvider;
        this.promptBuilder = Objects.requireNonNull(promptBuilder, "promptBuilder can not be null");
        this.toolHandler = Objects.requireNonNull(toolHandler, "toolHandler can not be null");
        this.schemaRegistry = Objects.requireNonNull(schemaRegistry, "schemaRegistry can not be null");
        this.actionInstanceBuilder = new ActionInstanceBuilder(llmProvider, schemaRegistry);
    }

    /**
     * 真实装配（生产口径：真实 GraphRAG 单例 + 真实 collector + 指定 provider）。
     * protected 是有意的：单测（TestWorkshopAIGenerateEndpoint）按
     * {@code createModuleService} 同款思路覆盖注入打桩 generator。
     */
    public static WorkshopAIGenerator newAIWorkshopGenerator(LLMProvider provider) {
        WorkshopAIGenerator testHook = TEST_GENERATOR_HOOK.get();
        if (testHook != null) {
            return testHook;
        }
        PromptBuilder promptBuilder = new PromptBuilder(
                new OntologyContextRetriever(
                        com.qlangtech.tis.plugin.ontology.graphrag.DefaultGraphRAGService.getInstance(),
                        // 域图懒就绪守卫：lambda 延迟取单例，检索真正发生时才启动嵌入式 Neo4j（首次需数秒）
                        (d) -> com.qlangtech.tis.plugin.ontology.sync.OntologyNeo4jSyncService.getInstance()
                                .ensureDomainGraphPopulated(d)),
                new WidgetProfileCollector(), new VariableProfileCollector());
        ComponentSchemaRegistry registry = new ComponentSchemaRegistry();
        return new WorkshopAIGenerator(provider, promptBuilder,
                new ToolHandler(registry), registry);
    }

    /** 供冒烟 / 端点层先建 bundle（一次检索）再走 {@link #selectComponents(PromptBuilder.SystemPromptBundle, String, ProgressCallback)} */
    public PromptBuilder getPromptBuilder() {
        return this.promptBuilder;
    }

    /**
     * 选型阶段：多轮 tool 循环（便捷入口）。
     *
     * @param ontologyDomainId 本体域 id（空本体在 buildSelectionPrompt 内 fail fast）
     * @param requirementDesc  用户需求描述（同时作为 user 消息内容）
     * @param cb               进度回调，可为 null（不关心进度）
     * @return 经白名单校验的选型结果
     * @throws GenerationException LLM 调用失败 / 回答解析失败 / 轮次超限未收敛 /
     *                             选型含白名单外 impl
     */
    public ComponentSelection selectComponents(String ontologyDomainId,
                                               String requirementDesc,
                                               ProgressCallback cb) {
        // system prompt（空本体已 fail-fast：MissingOntologyException）
        PromptBuilder.SystemPromptBundle bundle //
                = this.promptBuilder.buildSelectionPrompt(ontologyDomainId, requirementDesc);
        return selectComponents(bundle, requirementDesc, cb);
    }

    /**
     * 选型阶段：多轮 tool 循环（bundle 复用入口）。
     *
     * <p>调用方已持有 {@link PromptBuilder.SystemPromptBundle} 时（step-17 冒烟 /
     * step-20 端点）走本入口：一次 GraphRAG 检索，bundle 里的复用 OT 清单
     * （{@code getReusedObjectTypes()}）随后可直接喂给 {@link #generateInstances}，
     * 不必二次检索。
     */
    public ComponentSelection selectComponents(PromptBuilder.SystemPromptBundle bundle,
                                               String requirementDesc,
                                               ProgressCallback cb) {
        // 初始消息历史：system + user
        List<JSONObject> history = new ArrayList<>();
        JSONObject sysMsg = new JSONObject();
        sysMsg.put("role", "system");
        sysMsg.put("content", bundle.getPrompt());
        history.add(sysMsg);
        JSONObject userMsg = new JSONObject();
        userMsg.put("role", "user");
        userMsg.put("content", requirementDesc);
        history.add(userMsg);

        List<LLMTool> toolDefs = ToolHandler.toolDefinitions();
        SelectionJsonParser parser = new SelectionJsonParser();

        for (int round = 1; round <= MAX_TOOL_ROUNDS; round++) {
            LLMOptionParams params = new LLMOptionParams();
            params.setTools(toolDefs);
            params.setMessageHistory(new ArrayList<>(history));

            LLMProvider.LLMResponse resp = this.llmProvider.chatWithTools(
                    IAgentContext.createNull(),
                    new UserPrompt("workshop_ai_selection", requirementDesc),
                    List.of(), params);

            if (!resp.isSuccess()) {
                throw new GenerationException("选型轮 LLM 调用失败: "
                        + StringUtils.defaultString(resp.getErrorMessage()));
            }

            if (!resp.hasToolCalls()) {
                // 收敛：模型给出最终选型
                ComponentSelection selection = parser.parse(resp.getContent(), bundle);
                if (cb != null) {
                    cb.onProgress(100, "组件选型完成: widget " + selection.widgetImpls().size()
                            + " 个，variable " + selection.variableImpls().size()
                            + " 个，action " + selection.actionSpecs().size() + " 个");
                }
                logger.info("selection converged, rounds: {}, widgets: {}, variables: {}, actions: {}",
                        round, selection.widgetImpls(), selection.variableImpls(), selection.actionSpecs());
                return selection;
            }

            if (cb != null) {
                cb.onProgress(Math.min(round * 10, 80),
                        "选型第 " + round + " 轮，正在获取组件 schema: "
                                + resp.getToolCalls().stream()
                                .map(ToolCallResult::getName)
                                .collect(Collectors.joining(", ")));
            }

            // 执行 tool 并回喂：assistant(tool_calls) + tool(结果) 逐条追加
            history.add(LLMProvider.assistantToolCallsMsg(resp.getToolCalls()));
            for (ToolCallResult call : resp.getToolCalls()) {
                history.add(LLMProvider.toolResultMsg(call.getId(),
                        this.toolHandler.executeTool(call.getName(), call.getArguments())));
            }
        }

        // 超过轮次上限仍未收敛
        throw new GenerationException("选型未收敛: 超过 " + MAX_TOOL_ROUNDS
                + " 轮 tool 调用模型仍未给出最终选型");
    }

    // ===================================================================
    //  step-16: 生成主循环（逐实例小步生成 + 修复环）
    // ===================================================================

    /**
     * 生成阶段：先 Variable、再 Action（v3.1）、后 Widget 逐实例生成（每个实例独立
     * chatJson 轮，校验失败回喂修复）。顺序硬约束：Variable 全部生成后才生成 Widget——
     * widget 的 objectSetVar 引用变量 identity，identity 池需先就位；Action 先于 Widget——
     * 按钮的 actionId 引用 Action 名。
     *
     * <p>与设计文档草图的偏差（有意为之）：
     * <ul>
     *   <li><b>存量参数按 store 拆分</b>（{@code existingVarTypes} / {@code existingWidgetIds}
     *       取代草图的扁平 {@code Set<String> existingIds}）：悬空引用校验需要存量变量的
     *       <b>类型</b>，扁平集合会把「绑定到存量变量」误报成引用不存在；</li>
     *   <li><b>「整批校验」的修复路径实现为单实例累积校验</b>：每个实例的校验器都拿着
     *       「本批已生成 + 存量」的累积池（identity 池 / varId2Type），跨实例重名与悬空引用
     *       在肇事实例自己的修复环内就被回喂修复——与批级校验同保证、修复粒度更细；
     *       方法末尾的批级终验保留为防御网（正常路径不可达）。</li>
     * </ul>
     *
     * @param selection         选型结果（白名单已校验）
     * @param requirementDesc   用户需求描述
     * @param reusedOts         本批复用的本体对象类型名
     * @param ontologyDomainId  本体域 id（Action 前置校验 / 存量 Action 加载用；选型轮已用）
     * @param existingVarTypes  模块存量变量（identity → 类型；首次生成传空 map）
     * @param existingWidgetIds 模块存量 widget identity（首次生成传空 set）
     * @param cb                进度回调，可为 null；percent 按实例数比例推进，
     *                          message 形如 "已生成变量 订单列表(2/5)"
     * @return 已通过全部校验、尚未落盘的批产物（落盘由 step-18 消费）
     * @throws GenerationException profile 缺失 / LLM 调用失败 / 修复环用尽 /
     *                             Action 前置校验失败 / 整批终验未过
     */
    public GenerationBatch generateInstances(ComponentSelection selection,
                                             String requirementDesc,
                                             List<String> reusedOts,
                                             String ontologyDomainId,
                                             Map<String, VariableType> existingVarTypes,
                                             Set<String> existingWidgetIds,
                                             ProgressCallback cb) {
        // 既有调用方（TestGenerationLoop / TestRealProviderWorkshopSmoke）兼容入口：
        // 不消费草稿条目汇
        return generateInstances(selection, requirementDesc, reusedOts, ontologyDomainId,
                existingVarTypes, existingWidgetIds, cb, null);
    }

    public GenerationBatch generateInstances(ComponentSelection selection,
                                             String requirementDesc,
                                             List<String> reusedOts,
                                             String ontologyDomainId,
                                             Map<String, VariableType> existingVarTypes,
                                             Set<String> existingWidgetIds,
                                             ProgressCallback cb,
                                             Consumer<WorkshopDraftItem> itemSink) {
        Objects.requireNonNull(selection, "selection can not be null");
        Objects.requireNonNull(existingVarTypes, "existingVarTypes can not be null");
        Objects.requireNonNull(existingWidgetIds, "existingWidgetIds can not be null");

        int total = selection.variableImpls().size()
                + selection.actionSpecs().size() + selection.widgetImpls().size();
        if (total == 0) {
            throw new GenerationException("选型清单为空，无可生成实例");
        }

        Map<String, VariableProfile> varProfiles = this.promptBuilder.variableProfilesById();
        Map<String, WidgetProfile> widgetProfiles = this.promptBuilder.widgetProfilesById();
        // 草稿条目 id 发放器（1 起算，生成顺序即 id 序；重跑 = 新一轮 generateInstances
        // 从 1 重发 —— 注册器 resetForRerun 已清空旧条目，不会撞 id）
        java.util.concurrent.atomic.AtomicInteger draftIdSeq = new java.util.concurrent.atomic.AtomicInteger(0);

        // ══ 变量轮 ══
        List<WorkshopVariable> variables = new ArrayList<>();
        Map<String, VariableType> varId2Type = new LinkedHashMap<>(existingVarTypes);
        List<String> varNamePool = new ArrayList<>(existingVarTypes.keySet());
        int[] done = {0};
        for (String varImpl : selection.variableImpls()) {
            VariableProfile profile = requireProfile(varProfiles, varImpl, "variable");
            GenOutcome<WorkshopVariable> outcome = generateOne(varImpl,
                    this.schemaRegistry.getVariableSchema(varImpl),
                    WorkshopVariable.class,
                    PromptBuilder.buildVariableInstancePrompt(profile, requirementDesc,
                            reusedOts, List.copyOf(varNamePool)),
                    (v) -> validateOneVariable(v, varNamePool));
            WorkshopVariable variable = outcome.instance();
            variables.add(variable);
            varNamePool.add(variable.getName());
            varId2Type.put(variable.getName(), variable.getVariableType());
            done[0]++;
            if (itemSink != null) {
                itemSink.accept(new WorkshopDraftItem(draftIdSeq.incrementAndGet(), WorkshopDraftItem.DraftKind.variable,
                        variable.getName(), variable.getVariableType().name(),
                        List.of(), List.of()));
            }
            if (cb != null) {
                cb.onProgress(done[0] * 100 / total,
                        "已生成变量 " + variable.getName() + "(" + done[0] + "/" + total + ")"
                                + fixSuffix(outcome.fixRounds()));
            }
        }

        // ══ Action 轮（v3.1，ActionInstanceBuilder 混合模式）——action 名池先于 widget 生成 ══
        List<GeneratedAction> actions = new ArrayList<>();
        List<String> batchActionNames = new ArrayList<>();
        List<String> existingActionNames = loadExistingActionNames(ontologyDomainId);
        for (ActionSpec spec : selection.actionSpecs()) {
            GeneratedAction action = this.actionInstanceBuilder
                    .build(spec, ontologyDomainId, existingActionNames, batchActionNames);
            actions.add(action);
            batchActionNames.add(action.actionName());
            done[0]++;
            if (itemSink != null) {
                itemSink.accept(new WorkshopDraftItem(draftIdSeq.incrementAndGet(), WorkshopDraftItem.DraftKind.action,
                        action.actionName(), action.host().getDisplayName(),
                        List.of(), List.of()));
            }
            if (cb != null) {
                cb.onProgress(done[0] * 100 / total,
                        "已生成 Action " + action.actionName() + "(" + done[0] + "/" + total + ")");
            }
        }
        // widget prompt 的可绑定 action 名池（存量 + 本批新 Action）
        List<String> availableActions = new ArrayList<>(existingActionNames);
        availableActions.addAll(batchActionNames);

        // ══ Widget 轮（identity 池已含全部变量；prompt 额外携带 action 名池）══
        List<WorkshopWidget> widgets = new ArrayList<>();
        Set<String> widgetIdPool = new LinkedHashSet<>(existingWidgetIds);
        for (String wImpl : selection.widgetImpls()) {
            WidgetProfile profile = requireProfile(widgetProfiles, wImpl, "widget");

            GenOutcome<WorkshopWidget> widgetOutcome = generateOne(wImpl,
                    this.schemaRegistry.getWidgetSchema(wImpl),
                    WorkshopWidget.class,
                    PromptBuilder.buildWidgetInstancePrompt(profile, requirementDesc,
                            varNamePool, reusedOts, availableActions, List.copyOf(widgetIdPool)),
                    (w) -> validateOneWidget(w, widgetIdPool, varId2Type));
            WorkshopWidget widget = widgetOutcome.instance();
            widgets.add(widget);
            widgetIdPool.add(widget.id);
            done[0]++;
            if (itemSink != null) {
                itemSink.accept(new WorkshopDraftItem(draftIdSeq.incrementAndGet(), WorkshopDraftItem.DraftKind.widget,
                        widget.id, widget.title,
                        DraftRefsExtractor.extractVarRefs(widget.id, widget),
                        DraftRefsExtractor.extractActionRefs(widget)));
            }
            if (cb != null) {
                cb.onProgress(done[0] * 100 / total,
                        "已生成 widget " + widget.title + "(" + done[0] + "/" + total + ")"
                                + fixSuffix(widgetOutcome.fixRounds()));
            }
        }

        // ══ 整批终验（防御网）══
        List<ConfigValidator.ValidationError> batchErrors = new ArrayList<>();
        List<ConfigValidator.IdentityRef> batchRefs = new ArrayList<>();
        variables.forEach((v) -> batchRefs.add(new ConfigValidator.IdentityRef(v.getName(), "variable")));
        widgets.forEach((w) -> batchRefs.add(new ConfigValidator.IdentityRef(w.id, "widget")));
        Map<String, Set<String>> existingByKind = new HashMap<>();
        existingByKind.put("variable", existingVarTypes.keySet());
        existingByKind.put("widget", existingWidgetIds);
        batchErrors.addAll(this.configValidator.validateIdentities(batchRefs, existingByKind));
        for (WorkshopWidget w : widgets) {
            batchErrors.addAll(this.configValidator.validateBindings(
                    ConfigValidator.extractBindings(w.id, w), varId2Type));
        }
        batchErrors.addAll(this.configValidator.validateDefinitionConfigs(variables));
        if (!batchErrors.isEmpty()) {
            throw new GenerationException("整批校验未通过: "
                    + batchErrors.stream().map(ConfigValidator.ValidationError::message)
                    .collect(Collectors.joining("；")));
        }

        logger.info("generation batch done: variables={}, actions={}, widgets={}",
                variables.size(), actions.size(), widgets.size());
        return new GenerationBatch(variables, widgets, actions);
    }

    /** 存量 Action 名（actionName 查重 + widget prompt 名池）；加载失败降级为空清单 */
    private static List<String> loadExistingActionNames(String domainId) {
        if (StringUtils.isBlank(domainId)) {
            return List.of();
        }
        try {
            return Ontology.loadAllActions(domainId).stream()
                    .map(OntologyAction::getName).collect(Collectors.toList());
        } catch (Exception e) {
            logger.warn("load existing actions failed (treat as empty): {}", e.getMessage());
            return List.of();
        }
    }

    // ===================================================================
    //  step-20: 顶层编排（端点层 workshop_ai_generate 调用）
    // ===================================================================

    /**
     * step-22 向导路径：「只出草稿、不落盘」—— 选型（step-12）→ 生成（step-16/16.5）
     * → 页面拼装（v1 确定性），三段全部内存态。
     *
     * <p>逐实例草稿条目（{@link WorkshopDraftItem}）经 {@code itemSink} 推给
     * {@code WorkshopDraftRegistry}（SSE 实时上屏 + 留底）；调用方负责线程上下文铺底
     * （{@code WorkshopDraftRegistry#startDraft} / 端点层 supplyAsync 同款捕获-铺底-清除）。
     *
     * @param req      请求参数
     * @param cb       进度回调（可为 null）
     * @param itemSink 草稿条目汇（可为 null：旧端点一把梭路径不消费）
     * @return 草稿产物（活实例聚合，只能驻留服务端，不能序列化往返）
     * @throws GenerationException 全链路任何失败（消息可读）
     */
    public DraftArtifact generateDraft(GenerateRequest req, ProgressCallback cb,
                                       Consumer<WorkshopDraftItem> itemSink) {
        // ══ 选型 ══
        PromptBuilder.SystemPromptBundle bundle //
                = this.promptBuilder.buildSelectionPrompt(req.ontologyDomainId(), req.requirementDesc());
        ComponentSelection selection = selectComponents(bundle, req.requirementDesc(), cb);

        // ══ 生成（内存态校验）══
        GenerationBatch batch = generateInstances(selection, req.requirementDesc(),
                bundle.getReusedObjectTypes(), req.ontologyDomainId(),
                loadExistingVarTypes(req.ontologyDomainId(), req.moduleName()),
                loadExistingWidgetIds(req.ontologyDomainId(), req.moduleName()), cb, itemSink);

        // ══ 页面拼装（v1 确定性，不用 LLM）══
        com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage page //
                = new ComponentFactory().buildDefaultPage(
                batch.widgets(), this.promptBuilder.widgetProfilesById()
                        .values().stream()
                        .filter((p) -> selection.widgetImpls().contains(p.widgetType()))
                        .collect(java.util.stream.Collectors.toList()));

        return new DraftArtifact(batch, page, bundle.getReusedObjectTypes(),
                this.promptBuilder.widgetProfilesById());
    }

    /**
     * 顶层编排收口（step-20 旧端点路径，行为不变）：{@link #generateDraft} 一把梭 +
     * 落盘（step-18/19）→ {@link GenerationResult}。
     *
     * <p>进度节点：选型轮的逐轮消息 + 逐实例消息 + 落盘逐段消息全部经
     * {@code cb} 透传（端点层把回调转成 SSE PROGRESS 事件）。
     *
     * @param req 端点层解析出的请求参数
     * @param cb  进度回调（端点层 SSE 转发；可为 null）
     * @return 面向前端的生成摘要（SSE DONE 事件载荷）
     * @throws GenerationException 全链路任何失败（消息可读，端点层转 ERROR 事件）
     */
    public GenerationResult generate(GenerateRequest req, ProgressCallback cb) {
        DraftArtifact draft = generateDraft(req, cb, null);
        GenerationBatch batch = draft.batch();
        com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage page = draft.page();

        // ══ 落盘 ══
        // ⚠️ generate 可能跑在端点层的异步线程上（step-20 supplyAsync），线程上下文
        // （IPluginContext ThreadLocal）不会自动跟随新线程（ValueChangePipe 序列化等
        // 取数硬依赖它，memory 钉过）。端点层已捕获请求线程的实例并先行铺好
        // ThreadLocal（见 WorkshopModule.doWorkshopAIGenerate），此处直接取。
        List<String> persisted = new ComponentFactory().persist(batch, page,
                req.ontologyDomainId(), req.moduleName(),
                com.qlangtech.tis.util.IPluginContext.getThreadLocalInstance(), cb);

        // ══ 摘要 ══
        GenerationResult result = new GenerationResult(
                batch.variables().stream().map(WorkshopVariable::getName)
                        .collect(Collectors.toList()),
                batch.widgets().stream().map((w) -> w.id)
                        .collect(Collectors.toList()),
                batch.actions().stream().map(GeneratedAction::actionName)
                        .collect(Collectors.toList()),
                List.of(page.id),
                draft.reusedObjectTypes(),
                "生成完成：" + draft.describeSummary());
        logger.info("workshop_ai_generate done: persisted={} identities, result={}",
                persisted.size(), result);
        return result;
    }

    /** 模块存量变量（identity → 类型）；模块不存在 / 加载失败 → 空清单（增量生成的全量池） */
    private static Map<String, VariableType> loadExistingVarTypes(String domainId, String moduleName) {
        try {
            Map<String, VariableType> result = new LinkedHashMap<>();
            for (WorkshopVariable variable : WorkshopVariable.loadAll(domainId, moduleName)) {
                result.put(variable.getName(), variable.getVariableType());
            }
            return result;
        } catch (Exception e) {
            logger.warn("load existing variables failed (treat as empty): {}", e.getMessage());
            return Map.of();
        }
    }

    /** 模块存量 widget identity；模块不存在 / 加载失败 → 空清单 */
    private static java.util.Set<String> loadExistingWidgetIds(String domainId, String moduleName) {
        try {
            return com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore
                    .create(domainId, moduleName).listAll().stream()
                    .map((w) -> w.id).collect(Collectors.toCollection(java.util.LinkedHashSet::new));
        } catch (Exception e) {
            logger.warn("load existing widgets failed (treat as empty): {}", e.getMessage());
            return Set.of();
        }
    }

    /**
     * 单实例生成 + 修复环：首答与每次回喂修复都走完整
     * {@code chatJson → build → 校验} 链；校验错误与 JSON 畸形都会追加进
     * prompt 回喂（错误文本面向 LLM 可读，见 ValidationError / PluginInstanceBuilder）。
     *
     * @throws GenerationException LLM 调用失败，或 {@value #MAX_FIX_ROUNDS} 轮修复用尽仍未收敛
     */
    private <T extends Describable> GenOutcome<T> generateOne(String implFqcn,
                                                  ITISJsonSchema schema,
                                                  Class<T> expectType,
                                                  String initialPrompt,
                                                  Function<T, List<ConfigValidator.ValidationError>> validator) {
        String prompt = initialPrompt;
        String lastError = null;
        for (int fix = 0; fix <= MAX_FIX_ROUNDS; fix++) {
            LLMProvider.LLMResponse resp = this.llmProvider.chatJson(
                    IAgentContext.createNull(),
                    new UserPrompt("workshop_ai_generate", prompt),
                    List.of(), schema, new LLMOptionParams());
            if (!resp.isSuccess()) {
                throw new GenerationException("生成轮 LLM 调用失败 (impl=" + implFqcn + "): "
                        + StringUtils.defaultString(resp.getErrorMessage()));
            }
            try {
                T instance = this.instanceBuilder.build(resp.getContent(), expectType);
                List<ConfigValidator.ValidationError> errs = validator.apply(instance);
                if (errs.isEmpty()) {
                    if (fix > 0) {
                        logger.info("instance {} converged after {} fix round(s)", implFqcn, fix);
                    }
                    return new GenOutcome<>(instance, fix);
                }
                List<String> messages = errs.stream()
                        .map(ConfigValidator.ValidationError::message).collect(Collectors.toList());
                lastError = String.join("；", messages);
                prompt = appendErrors(prompt, messages);
            } catch (Exception e) {
                // JSON 畸形 / 管线失败同样回喂修复
                lastError = StringUtils.defaultIfBlank(e.getMessage(), e.getClass().getName());
                prompt = appendErrors(prompt, List.of(lastError));
            }
        }
        throw new GenerationException("实例生成失败(重试 " + MAX_FIX_ROUNDS + " 次后仍未收敛): impl="
                + implFqcn + "，最后错误: " + lastError);
    }

    /** 单实例生成产物（实例 + 修复轮次——轮次进进度消息，step-17 冒烟观察重试分布用） */
    private record GenOutcome<T extends Describable>(T instance, int fixRounds) {
    }

    private static String fixSuffix(int fixRounds) {
        return fixRounds > 0 ? "（修复 " + fixRounds + " 轮）" : "";
    }

    /** 错误回喂格式：原 prompt + 明确指令 + 逐条错误（面向 LLM 可读，指向实例与字段） */
    private static String appendErrors(String prompt, List<String> errors) {
        return prompt + "\n\n# 上一次输出的问题（必须全部修正后，重新输出完整 JSON）\n- "
                + String.join("\n- ", errors);
    }

    /** 变量单实例校验：identity（对照累积池）+ definitionConfig 组合 */
    private List<ConfigValidator.ValidationError> validateOneVariable(
            WorkshopVariable variable, List<String> varNamePool) {
        List<ConfigValidator.ValidationError> errors = new ArrayList<>();
        errors.addAll(this.configValidator.validateIdentities(
                List.of(StringUtils.trimToEmpty(variable.getName())),
                Set.copyOf(varNamePool), "variable"));
        errors.addAll(this.configValidator.validateDefinitionConfigs(List.of(variable)));
        return errors;
    }

    /** widget 单实例校验：identity（对照累积池）+ 绑定引用（对照累积 varId2Type） */
    private List<ConfigValidator.ValidationError> validateOneWidget(
            WorkshopWidget widget, Set<String> widgetIdPool, Map<String, VariableType> varId2Type) {
        List<ConfigValidator.ValidationError> errors = new ArrayList<>();
        errors.addAll(this.configValidator.validateIdentities(
                List.of(StringUtils.trimToEmpty(widget.id)),
                Set.copyOf(widgetIdPool), "widget"));
        errors.addAll(this.configValidator.validateBindings(
                ConfigValidator.extractBindings(StringUtils.trimToEmpty(widget.id), widget), varId2Type));
        return errors;
    }

    /** profile 缺失即 fail fast（选型清单与 collector 产物不同步 = 上游出了问题） */
    private static <P> P requireProfile(Map<String, P> profiles, String impl, String kind) {
        P profile = profiles.get(impl);
        if (profile == null) {
            throw new GenerationException(kind + " impl 不在 profile 清单内: " + impl
                    + "，可用清单: " + profiles.keySet());
        }
        return profile;
    }
}
