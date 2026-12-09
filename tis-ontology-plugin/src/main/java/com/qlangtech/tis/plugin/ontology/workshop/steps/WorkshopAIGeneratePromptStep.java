package com.qlangtech.tis.plugin.ontology.workshop.steps;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.ai.GenerateRequest;
import com.qlangtech.tis.plugin.ontology.workshop.ai.WorkshopAIGenerator;
import com.qlangtech.tis.plugin.ontology.workshop.ai.WorkshopDraftRegistry;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

import static com.qlangtech.tis.plugin.ontology.impl.infer.InferOntologyFromLLMStep1.getOntologyPluginMeta;

/**
 * Workshop AI 生成向导（step-22）Step2：AI 生成提示词。
 *
 * <p>{@code processPreSaved}（用户在本步点「下一步」）触发草稿生成：
 * 取 Step1 的模块名 + 本步骤的需求描述组装 {@link GenerateRequest}，
 * {@code WorkshopDraftRegistry.resetForRerun + startDraft} 异步执行
 * {@code WorkshopAIGenerator.generateDraft}（<b>不落盘</b>），本方法立即返回不阻塞
 * 步骤提交（Infer 流程 Prompt 步同款异步口径）。Step3 预览页经 SSE 消费逐实例草稿条目。
 *
 * <p>「重新生成」语义：每次本步保存都先 {@code resetForRerun}（停旧任务 + 清条目 +
 * 复位启动闸）再启动 —— 未落盘的草稿可以无限次重跑，零残留。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
@SuppressWarnings("all")
public class WorkshopAIGeneratePromptStep extends OneStepOfMultiSteps {

    private static final Logger logger = LoggerFactory.getLogger(WorkshopAIGeneratePromptStep.class);

    /**
     * 需求描述长度上限（prompt 原料防滥用；与旧端点
     * {@code AI_GENERATE_REQUIREMENT_MAX_LEN} 同值）
     */
    public static final int REQUIREMENT_MAX_LEN = 2000;

    /**
     * LLM Provider（候选经 json creator {@code LLMProvider.useable()} 动态下发）
     */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 1, validate = {Validator.identity, Validator.require})
    public String llmProvider;

    @FormField(type = FormFieldType.TEXTAREA, ordinal = 2, validate = {Validator.require})
    public String requirementDesc;

    @Override
    protected void processPreSaved(IPluginContext pluginContext, Context currentCtx,
                                   OneStepOfMultiSteps[] preSavedStepPlugins) {
        super.processPreSaved(pluginContext, currentCtx, preSavedStepPlugins);

        if (!isRealSaveRequest(pluginContext, currentCtx)) {
            // 编辑框回填渲染（do_get_manipuldate_plugin → getInstancePropsJson →
            // processCurrentStep）也会走到这里 —— 不能误触草稿重生成
            return;
        }

        if (StringUtils.length(this.requirementDesc) > REQUIREMENT_MAX_LEN) {
            throw new IllegalStateException("需求描述长度不能超过 " + REQUIREMENT_MAX_LEN + " 字符");
        }
        // 前置步骤经参数数组取（本请求里只有当前步会写入 ctx，getPreviousStepInstance
        // 拿不到 —— InferOntologyFromLLMStep2Prompt 同款口径）
        WorkshopModuleConfigStep step1 //
                = (WorkshopModuleConfigStep) preSavedStepPlugins[Step.Step1.getStepIndex()];
       // OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta();
        OntologyPluginMeta meta = getOntologyPluginMeta(pluginContext, Optional.of(currentCtx));
        String domain = meta.getDomain();

        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(domain, step1.name);
        // 重跑语义：每次到达本步都清场再启动（未落盘草稿可无限重跑、零残留）
        registry.resetForRerun();

        final LLMProvider provider;
        if (WorkshopAIGenerator.TEST_GENERATOR_HOOK.get() != null) {
            // 测试钩子场景：打桩 generator 自带 provider mock，跳过真实选取
            provider = null;
        } else {
            provider = LLMProvider.load(pluginContext, this.llmProvider);
        }

        GenerateRequest request = new GenerateRequest(domain, step1.name,
                this.requirementDesc, StringUtils.defaultString(this.llmProvider));
        boolean started = registry.startDraft(request,
                WorkshopAIGenerator.newAIWorkshopGenerator(provider), null);
        logger.info("workshop draft generation {} for module [{}], domain [{}]",
                started ? "started" : "already running (skipped)", step1.name, domain);
    }

    /**
     * 保存链判别：向导步骤提交 / 最终提交统一走 manipulate 弹窗保存，plugin meta
     * hetero = {@code noStore}（manipulate-plugin / addManipulate 弹窗两处固定）；而
     * 编辑框回填渲染（{@code do_get_manipuldate_plugin} →
     * {@code MultiStepsHostPluginFormProperties.getInstancePropsJson} →
     * {@code processCurrentStep}）携带的是宿主域 meta（如 {@code ontology-domain}）。
     * {@code processPreSaved} 两条链路都会经过 —— 以此防止「打开编辑框」误触
     * 生成 / 校验逻辑。
     */
    static boolean isRealSaveRequest(IPluginContext pluginContext, Context currentCtx) {
        try {
            return WorkshopAIGeneratePreviewStep.isNoStoreMeta(pluginContext, currentCtx);
        } catch (Exception e) {
            return false;
        }
    }

    @TISExtension
    public static class Desc extends OneStepOfMultiSteps.BasicDesc {
        public Desc() {
            super();
            // ⚠️ 候选集必须惰性求值：@TISExtension 描述符可能在启动扫描期/无请求上下文
            // 的线程里被实例化，LLMProvider.getExistProviders() 构造期急切取
            // ThreadLocal IPluginContext 会 NPE（FieldRefConfig creator 惰性三坑同款）。
            // loadAll + isAvailable 过滤与端点层缺省 provider 选取同口径。
            this.registerSelectOptions("llmProvider", () ->
                    LLMProvider.loadAll(IPluginContext.getThreadLocalInstance().getLoginUser())
                            .stream().filter(LLMProvider::isAvailable).collect(java.util.stream.Collectors.toList()));
        }

        @Override
        public OneStepOfMultiSteps.Step getStep() {
            return OneStepOfMultiSteps.Step.Step2;
        }

        @Override
        public Optional<OneStepOfMultiSteps.BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            return Optional.of(new WorkshopAIGeneratePreviewStep.Desc());
        }

        @Override
        public String getStepDescription() {
            return "AI 生成";
        }
    }
}
