package com.qlangtech.tis.plugin.ontology.workshop.steps;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.datax.job.SSEEventWriter;
import com.qlangtech.tis.datax.job.SSERunnable;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.infer.InferOntologyFromLLMStep1;
import com.qlangtech.tis.plugin.ontology.workshop.ai.DraftDependencyValidator;
import com.qlangtech.tis.plugin.ontology.workshop.ai.WorkshopDraftRegistry;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.trigger.util.JsonUtil;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

/**
 * Workshop AI 生成向导（step-22）Step3（末步）：生成草稿预览。
 *
 * <p>进入本步时生成已在 Step2 异步启动；本步骤表单字段
 * {@code draftItems}（MULTI_SELECTABLE tuplelist）经
 * {@code WorkshopDraftItemCreatorFactory#appendExternalJsonProp} 注入注册器全量条目作
 * 首屏数据，SSE（{@code LLM_WORKSHOP_DRAFT_RECORD} 逐实例 + {@code AI_AGNET_DONE}
 * 收口）补实时增量；用户逐条勾选否决（依赖校验见
 * {@code DraftDependencyValidator}）后随最终提交回传 selected 态。
 *
 * <p><b>真正落盘不在本步骤</b>：末步保存的 processPreSaved 只做「生成已完成 +
 * 依赖完整性」两道前置校验；实际持久化由 WorkshopModule 宿主的
 * {@code afterManipuldateProcess} 按 skipIds 过滤后执行。
 *
 * <p>HTTP 扩展动作（前端预览组件经 {@code plugin_action impl=<本 Desc>} 调用）：
 * <table>
 *   <tr><th>type</th><th>语义</th></tr>
 *   <tr><td>（缺省）</td><td>开 SSE 流：订阅注册器，逐实例 DRAFT_RECORD，完成收 DONE/ERROR</td></tr>
 *   <tr><td>{@code stop}</td><td>终止在跑的生成任务</td></tr>
 *   <tr><td>{@code resume}</td><td>停旧 + 清条目 + 用最后一次请求参数重启生成（前端随后重开 SSE）</td></tr>
 *   <tr><td>{@code getDraftItemDetail&id=}</td><td>查单条草稿条目 JSON</td></tr>
 * </table>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
@SuppressWarnings("all")
public class WorkshopAIGeneratePreviewStep extends OneStepOfMultiSteps {

    private static final Logger logger = LoggerFactory.getLogger(WorkshopAIGeneratePreviewStep.class);

    /**
     * SSE 等待上限（分钟）—— 多轮 LLM 生成的长任务收敛点（与旧端点同值）
     */
    public static final int AI_DRAFT_MAX_WAIT_MINUTES = 30;

    @FormField(type = FormFieldType.MULTI_SELECTABLE, ordinal = 1, validate = {Validator.require})
    public List<WorkshopDraftItem> draftItems;

    /**
     * 当前请求是否为向导保存链；包内共享，Step2 的防误触发守卫复用
     * （见 {@code WorkshopAIGeneratePromptStep#isRealSaveRequest}）。
     *
     * <p>⚠️ 请求里有<b>两层 plugin meta，判别必须走路由层</b>：
     * <ul>
     *   <li><b>路由层</b>：URL query {@code plugin=noStore:require}（{@code openPluginDialog}
     *       的 {@code pluginTp} 经 {@code setPluginMeta} 进保存 URL）→
     *       {@code PluginItems.getStore} 据此分流 {@code noSaveStore}。经
     *       {@code pluginContext.getPluginMeta()}（BasicModule 读 {@code plugin} 参数现解析）可达；</li>
     *   <li><b>域层</b>：POST body {@code manipulatePluginMeta=ontology-domain:...}（父层域 meta，
     *       供 {@code ManipuldateUtils}/{@code getOntologyPluginMeta} 取 domain 与 update 标志）
     *       —— 名字恒为 {@code ontology-domain}，拿它比对 noStore 恒 false（踩过的坑）；</li>
     *   <li>citrus ctx 属性（KEY_PLUGIN_META）：保存链（doSavePluginConfig）全程无人 put，
     *       无参 {@code createPluginMeta()} 在保存链必 null——也不可用。</li>
     * </ul>
     */
    static boolean isNoStoreMeta(IPluginContext pluginContext) {
        for (com.qlangtech.tis.util.IUploadPluginMeta m : pluginContext.getPluginMeta()) {
            if (m instanceof UploadPluginMeta meta && com.qlangtech.tis.util.HeteroEnum.noStore
                    .getIdentity().equals(meta.getName())) {
                return true;
            }
        }
        return false;
    }

    /**
     * tuplelist 字段候选静态 getter（json {@code enum} 键消费）；
     * 行数据本体经 {@code WorkshopDraftItemCreatorFactory#appendExternalJsonProp} 注入，
     * 这里恒空（Infer 同款口径）。
     */
    public static List<WorkshopDraftItem> getDraftItems() {
        return java.util.Collections.emptyList();
    }

    @Override
    protected void processPreSaved(IPluginContext pluginContext, Context currentCtx,
                                   OneStepOfMultiSteps[] preSavedStepPlugins) {
        super.processPreSaved(pluginContext, currentCtx, preSavedStepPlugins);

        if (!WorkshopAIGeneratePromptStep.isRealSaveRequest(pluginContext)) {
            // 编辑框回填渲染不校验（最终提交才校验，见类注释）
            return;
        }

        WorkshopModuleConfigStep step1 //
                = (WorkshopModuleConfigStep) preSavedStepPlugins[Step.Step1.getStepIndex()];
        // meta 从请求参数自建（无参 createPluginMeta 读 citrus ctx 属性且
        // requireNonNull —— doSavePluginConfig 链没人 put，必炸；Infer Step2Prompt 同款口径）
        OntologyPluginMeta meta //
                = InferOntologyFromLLMStep1.getOntologyPluginMeta(pluginContext, Optional.of(currentCtx));
        WorkshopDraftRegistry registry //
                = WorkshopDraftRegistry.get(meta.getDomain(), step1.name, true);

        if (!registry.isComplete()) {
            throw new IllegalStateException("AI 生成尚未完成，请稍候（或在预览页等待生成结束）");
        }
        if (registry.isFailed()) {
            throw new IllegalStateException("AI 生成失败：" + StringUtils.defaultString(registry.getErrorMessage())
                    + "，请回上一步调整提示词后重新生成");
        }
        if (CollectionUtils.isEmpty(this.draftItems) && CollectionUtils.isNotEmpty(registry.getItems())) {
            // 提交行缺失：把注册器当前条目视为全选（正常路径前端必回传，防御网）
            this.draftItems = registry.getItems();
        }
        List<String> violations = DraftDependencyValidator.validate(this.draftItems);
        if (!violations.isEmpty()) {
            throw new IllegalStateException("勾选结果未通过依赖校验："
                    + String.join("；", violations));
        }
    }

    @TISExtension
    public static final class Desc extends OneStepOfMultiSteps.BasicDesc {

        @Override
        public OneStepOfMultiSteps.Step getStep() {
            return OneStepOfMultiSteps.Step.Step3;
        }

        @Override
        public Optional<OneStepOfMultiSteps.BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            return Optional.empty();
        }

        @Override
        public String getStepDescription() {
            return "生成预览";
        }

        // ==============================================================
        //  HTTP 扩展动作（SSE / stop / resume / 详情），BasicInfterExecuteDesc 同款
        // ==============================================================

        @Override
        public void httpProcess(IControlMsgHandler paramGetter, IPluginContext pluginContext,
                                Context context) throws Exception {
            List<UploadPluginMeta> metas = pluginContext.getPluginMeta();
            for (UploadPluginMeta meta : metas) {
                UploadPluginMeta.putPluginMeta(context, meta);
                break;
            }
            OntologyPluginMeta ometa = OntologyPluginMeta.createPluginMeta();
            // domain 取 plugin meta extraParam；模块名前端显式上送（向导前端持有
            // Step1 表单数据，SSE GET 参数只能进 query string）
            String domain = ometa.getDomain();
            String moduleName = paramGetter.getString("name");
            WorkshopDraftRegistry registry = WorkshopDraftRegistry.get(domain, moduleName, false);
            if (registry == null) {
                throw new IllegalStateException("模块 [" + moduleName + "] 没有进行中的草稿生成，"
                        + "请回到「AI 生成」步骤重新执行");
            }

            final String type = paramGetter.getString("type");
            if ("getDraftItemDetail".equals(type)) {
                int id = Integer.parseInt(paramGetter.getString("id"));
                pluginContext.setBizResult(context, registry.findById(id).toJson());
                return;
            }
            if ("stop".equals(type)) {
                registry.stop();
                return;
            }
            if ("resume".equals(type)) {
                // 停旧 + 清场 + 用最后一次请求参数重启；前端收到成功响应后自行重开 SSE
                boolean restarted = registry.restart();
                if (!restarted) {
                    logger.warn("workshop draft [{}] restart failed: no last request recorded",
                            WorkshopDraftRegistry.registryKey(domain, moduleName));
                }
                return;
            }

            // ══ 缺省：开 SSE 流 ══
            SSEEventWriter sseWriter = paramGetter.getEventStreamWriter();
            CountDownLatch countDown = new CountDownLatch(1);
            Flow.Subscriber<WorkshopDraftItem> subscriber = new Flow.Subscriber<WorkshopDraftItem>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(WorkshopDraftItem item) {
                    try {
                        sseWriter.writeSSEEvent(SSERunnable.SSEEventType.LLM_WORKSHOP_DRAFT_RECORD,
                                JsonUtil.toString(item.toJson(), false));
                    } catch (Exception e) {
                        logger.warn("write workshop draft record SSE failed: {}", e.getMessage());
                    }
                }

                @Override
                public void onError(Throwable throwable) {
                    logger.warn("workshop draft subscriber error: {}", throwable.getMessage());
                    countDown.countDown();
                }

                @Override
                public void onComplete() {
                    countDown.countDown();
                }
            };
            registry.subscribe(subscriber);

            if (!countDown.await(AI_DRAFT_MAX_WAIT_MINUTES, TimeUnit.MINUTES)) {
                sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_ERROR,
                        JsonUtil.toString(new com.alibaba.fastjson.JSONObject(
                                java.util.Map.of("message",
                                        "草稿生成超时（等待上限 " + AI_DRAFT_MAX_WAIT_MINUTES + " 分钟）")), false));
                return;
            }
            // 收口：失败推 ERROR（消息可读），成功推 DONE（摘要）
            if (registry.isFailed()) {
                sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_ERROR,
                        JsonUtil.toString(new com.alibaba.fastjson.JSONObject(
                                java.util.Map.of("message", registry.getErrorMessage())), false));
            } else {
                com.alibaba.fastjson.JSONObject donePayload = new com.alibaba.fastjson.JSONObject();
                donePayload.put("success", true);
                donePayload.put("artifact", registry.getArtifact() == null ? ""
                        : registry.getArtifact().describeSummary());
                donePayload.put("items", registry.getItems().size());
                sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_DONE,
                        JsonUtil.toString(donePayload, false));
            }
        }
    }
}
