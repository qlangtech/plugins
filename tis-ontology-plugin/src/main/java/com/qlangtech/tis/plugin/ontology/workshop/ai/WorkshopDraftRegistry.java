package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.DraftArtifact;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.SubmissionPublisher;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Workshop AI 生成向导（step-22）：草稿注册器 —— 「确认前不落盘」机制的状态承载体。
 *
 * <p>照 Infer 流程 {@code DeserializeOntologyRes} 的内存注册器口径：
 * <ul>
 *   <li>按 {@code domainId + "/" + moduleName} 维护单实例（单机内存态，与 Infer 一致）；</li>
 *   <li>{@code startSignal} CAS 防同模块并发重复启动（重跑前须 {@link #stop} + {@link #resetForRerun}）；</li>
 *   <li>逐实例草稿条目经 {@link SubmissionPublisher} 推给 Step3 SSE 订阅者实时上屏，
 *       同时在 {@link #items} 留底（字段 enum 载荷 / findById / 最终落盘过滤共用）；</li>
 *   <li>条目 id 由生成侧顺序发放（{@code WorkshopAIGenerator#generateInstances} 内
 *       1 起算），是 Step3 勾选否决（skipIds）的稳定记账键；重跑清场即失效；</li>
 *   <li>完成后再次订阅立即收 onComplete（「先订阅时已 complete 则立即 onComplete」
 *       契约，{@code DeserializeOntologyRes#subscribe} 同款）。</li>
 * </ul>
 *
 * <p>生命周期：Step2（提示词步骤）{@code processPreSaved} → {@link #startDraft}
 * 异步执行 {@code WorkshopAIGenerator.generateDraft}（不落盘）→ Step3 SSE 消费 /
 * 勾选 → WorkshopModule 宿主 {@code afterManipuldateProcess} 取
 * {@link #getArtifact()} 按选中 id 过滤落盘 → {@link #remove} 注销。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class WorkshopDraftRegistry {

    private static final Logger logger = LoggerFactory.getLogger(WorkshopDraftRegistry.class);

    private static final ConcurrentMap<String, WorkshopDraftRegistry> registries = new ConcurrentHashMap<>();

    private static final ExecutorService draftExecutor = Executors.newCachedThreadPool();

    /**
     * stop 时等待旧任务退出的上限（秒），避免新旧任务并发执行（Infer 同款）
     */
    private static final int STOP_AWAIT_SECONDS = 30;

    public static String registryKey(String domainId, String moduleName) {
        return StringUtils.isEmpty(domainId) || StringUtils.isEmpty(moduleName)
                ? domainId + "/" + moduleName
                : domainId.trim() + "/" + moduleName.trim();
    }

    public static WorkshopDraftRegistry getOrCreate(String domainId, String moduleName) {
        return registries.computeIfAbsent(registryKey(domainId, moduleName),
                (k) -> new WorkshopDraftRegistry(domainId, moduleName));
    }

    /**
     * @param validateNull true = 不存在时抛错（最终落盘链用）；false = 允许 null
     *                     （Step3 httpProcess 探测用）
     */
    public static WorkshopDraftRegistry get(String domainId, String moduleName, boolean validateNull) {
        WorkshopDraftRegistry registry = registries.get(registryKey(domainId, moduleName));
        if (validateNull) {
            Objects.requireNonNull(registry, "workshop draft registry of [" + registryKey(domainId, moduleName)
                    + "] can not be null，请先在提示词步骤重新执行生成");
        }
        return registry;
    }

    public static void remove(String domainId, String moduleName) {
        registries.remove(registryKey(domainId, moduleName));
    }

    /**
     * 按 domain 查活动草稿注册器（Step3 字段 enum 载荷渲染时前端尚不知道 moduleName，
     * 走此查询）。同 domain 并发多个模块向导是非目标场景（一个创建流程一份草稿）；
     * 若真共存，返回最近更新的一个。
     */
    public static WorkshopDraftRegistry findActiveByDomain(String domainId) {
        WorkshopDraftRegistry best = null;
        for (WorkshopDraftRegistry r : registries.values()) {
            if (!domainId.equals(r.domainId)) {
                continue;
            }
            if (best == null || r.lastActiveAt > best.lastActiveAt) {
                best = r;
            }
        }
        return best;
    }

    private final String domainId;
    private final String moduleName;
    private final SubmissionPublisher<WorkshopDraftItem> publisher = new SubmissionPublisher<>();
    private final List<WorkshopDraftItem> items = new ArrayList<>();
    /**
     * CAS 启动闸：true = 已有任务在跑（或已跑完未复位）
     */
    private final AtomicBoolean startSignal = new AtomicBoolean(false);

    private volatile boolean complete = false;
    private volatile boolean failed = false;
    private volatile String errorMessage;
    private volatile DraftArtifact artifact;
    private volatile Future<?> runningFuture;
    /**
     * 最近一次启动参数（resume 重启用；startDraft 时记录）
     */
    private volatile GenerateRequest lastRequest;
    private volatile WorkshopAIGenerator lastGenerator;
    /**
     * 最近活动时间戳（{@link #findActiveByDomain} 挑选用）
     */
    private volatile long lastActiveAt = System.currentTimeMillis();

    private WorkshopDraftRegistry(String domainId, String moduleName) {
        this.domainId = Objects.requireNonNull(domainId, "domainId can not be null");
        this.moduleName = Objects.requireNonNull(moduleName, "moduleName can not be null");
    }

    public String getDomainId() {
        return this.domainId;
    }

    public String getModuleName() {
        return this.moduleName;
    }

    // ==================================================================
    //  条目管理
    // ==================================================================

    /**
     * 逐实例生成完成即调用：留底 + 推流（SSE 订阅者实时上屏）。
     * 调用方是生成线程（{@link #startDraft} 的任务体），天然串行。
     */
    public void addDraftItem(WorkshopDraftItem item) {
        Objects.requireNonNull(item, "item can not be null");
        this.lastActiveAt = System.currentTimeMillis();
        synchronized (this.items) {
            this.items.add(item);
        }
        this.publisher.submit(item);
    }

    public List<WorkshopDraftItem> getItems() {
        synchronized (this.items) {
            return new ArrayList<>(this.items);
        }
    }

    public WorkshopDraftItem findById(int id) {
        synchronized (this.items) {
            return this.items.stream().filter((i) -> i.getId() == id)
                    .findFirst().orElseThrow(() -> new IllegalStateException(
                            "can not find " + WorkshopDraftItem.class.getSimpleName()
                                    + " with relevant id:" + id));
        }
    }

    /**
     * 订阅草稿流。两段契约：
     * <ol>
     *   <li>「先订阅时已 complete 则立即 onComplete」（{@code DeserializeOntologyRes#subscribe}
     *       同款）；</li>
     *   <li>未完成时先把<b>存量条目</b>重放给新订阅者再挂 publisher —— 防竞态：SSE 订阅
     *       晚于生成启动时（Step3 表单渲染 → SSE 建连有间隙），若不重放，先生成的条目
     *       对晚到的订阅者永久丢失（前端首屏载荷与重放按 id 合并去重）。</li>
     * </ol>
     */
    public void subscribe(java.util.concurrent.Flow.Subscriber<? super WorkshopDraftItem> subscriber) {
        if (this.complete) {
            subscriber.onComplete();
            logger.info("workshop draft generation has complete, notify subscriber immediately");
            return;
        }
        synchronized (this.items) {
            for (WorkshopDraftItem existing : this.items) {
                try {
                    subscriber.onNext(existing);
                } catch (Throwable t) {
                    logger.warn("replay workshop draft item to late subscriber failed: {}", t.getMessage());
                }
            }
            // 与 addDraftItem 同锁：快照与挂订阅之间不会有条目漏发/重发
            this.publisher.subscribe(subscriber);
        }
    }

    // ==================================================================
    //  状态
    // ==================================================================

    public boolean isComplete() {
        return this.complete;
    }

    public boolean isFailed() {
        return this.failed;
    }

    public String getErrorMessage() {
        return this.errorMessage;
    }

    /**
     * @return 草稿产物；生成未完成/失败时为 null（调用方先看 {@link #isComplete()}）
     */
    public DraftArtifact getArtifact() {
        return this.artifact;
    }

    // ==================================================================
    //  启动 / 停止 / 重置
    // ==================================================================

    /**
     * 异步启动草稿生成（CAS 通过才真正提交；重复调用是静默 no-op 并返回 false，
     * 与 Infer 口径一致 —— 前端重复点击「生成」不会重复起任务）。
     *
     * <p>线程上下文：processPreSaved 运行在请求线程，ThreadLocal 不跟随新线程 ——
     * worker 使用 {@link #contextWithGenerateMeta} 合成的专用上下文（携带 domain+workshop
     * 合成 meta），其余能力委托请求线程捕获的真实 context；finally 清除。
     *
     * @return true = 本调用启动了任务；false = 已有任务在跑
     */
    public boolean startDraft(GenerateRequest req, WorkshopAIGenerator generator, Consumer<String> progressSink) {
        if (!this.startSignal.compareAndSet(false, true)) {
            logger.info("has not acquire the start lock for workshop draft [{}]", registryKey(domainId, moduleName));
            return false;
        }
        this.lastRequest = Objects.requireNonNull(req, "req can not be null");
        this.lastGenerator = Objects.requireNonNull(generator, "generator can not be null");
        this.lastActiveAt = System.currentTimeMillis();
        final IPluginContext capturedContext = IPluginContext.getThreadLocalInstance();
        final IPluginContext workerContext = contextWithGenerateMeta(capturedContext, req);
        this.complete = false;
        this.failed = false;
        this.errorMessage = null;
        this.artifact = null;
        Future<?> future = draftExecutor.submit(() -> {
            boolean faild = true;
            try {
                IPluginContext.setPluginContext(workerContext);
                DraftArtifact result = generator.generateDraft(req, (percent, message) -> {
                    if (progressSink != null) {
                        progressSink.accept(message);
                    }
                }, this::addDraftItem);
                this.artifact = result;
                faild = false;
                logger.info("workshop draft [{}] generated: {}", registryKey(domainId, moduleName),
                        result.describeSummary());
            } catch (Throwable e) {
                this.errorMessage = (e instanceof GenerationException ge)
                        ? ge.getMessage() : "草稿生成失败: " + e.getMessage();
                logger.warn("workshop draft [{}] generate failed: {}", registryKey(domainId, moduleName),
                        this.errorMessage, e);
            } finally {
                this.runningFuture = null;
                this.complete = true;
                this.failed = faild;
                notifySubscribersComplete();
                IPluginContext.setPluginContext(null);
            }
        });
        this.runningFuture = future;
        return true;
    }

    /**
     * worker 线程专用 IPluginContext：{@code getContext()} 返回携带合成 meta
     * （domain=请求域 id、workshop=请求模块名）的 {@link DefaultContext}，
     * 其余方法委托给请求线程捕获的真实 context。
     *
     * <p>为什么不用「绑定请求线程的 struts2 ActionContext」：creator
     * （WidgetOptionHelper.createVariableCreator）与选项供给（loadCurrentModuleVariables）
     * 都经 {@code OntologyPluginMeta.createPluginMeta()} 无参版读 KEY_PLUGIN_META，并要求
     * meta 携带 domain + workshop（KEY_WORKSHOP）两个 extraParam——而向导 Step2 提交的
     * 是域级 manipulate meta，<b>不带 workshop</b>（模块名正是本次向导里才确定的，前端
     * 无从传入），绑定了也会炸 "workshop can not be empty"。故直接合成 GenerateRequest
     * 形状的 meta（{@code ComponentFactory.saveVariable} 同款姿势），与 struts2 介质解耦、
     * 零污染请求上下文。经 citrus 接口泛型存取，不直引 struts2 类（插件模块编译类路径
     * 无 struts2-core）。
     */
    private static IPluginContext contextWithGenerateMeta(IPluginContext delegate, GenerateRequest req) {
        UploadPluginMeta meta = UploadPluginMeta.create(Ontology.ONTOLOGY)
                .putExtraParams(OntologyDomain.NAME_ONTOLOGY_DOMAIN, req.ontologyDomainId())
                .putExtraParams(OntologyDomain.KEY_WORKSHOP, req.moduleName());
        DefaultContext metaCtx = new DefaultContext();
        metaCtx.put(UploadPluginMeta.KEY_PLUGIN_META, meta);
        return (IPluginContext) Proxy.newProxyInstance(IPluginContext.class.getClassLoader(),
                new Class<?>[]{IPluginContext.class},
                (proxy, method, args) -> {
                    if ("getContext".equals(method.getName()) && method.getParameterCount() == 0) {
                        return metaCtx;
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    /**
     * 重跑（Step3 预览页「重新生成」按钮）：停旧任务 + 清场 + 用最后一次启动参数
     * 重启生成。前提是 {@link #startDraft} 至少成功执行过一次（lastRequest 已记录）。
     *
     * @return true = 已重启；false = 无历史启动参数（提示词步骤尚未执行过）
     */
    public boolean restart() {
        if (this.lastRequest == null || this.lastGenerator == null) {
            return false;
        }
        resetForRerun();
        return startDraft(this.lastRequest, this.lastGenerator, null);
    }

    /**
     * 终止在跑任务（若在跑）：置位由 future.cancel 中断传达，最多等
     * {@value #STOP_AWAIT_SECONDS} 秒旧任务退出。
     *
     * @return 是否取消了在跑任务
     */
    public boolean stop() {
        Future<?> future = this.runningFuture;
        if (future == null) {
            return false;
        }
        future.cancel(true);
        logger.info("stopWorkshopDraft: cancelled running future for [{}]", registryKey(domainId, moduleName));
        try {
            future.get(STOP_AWAIT_SECONDS, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException e) {
            logger.warn("stopWorkshopDraft: old task not exit within {}s for [{}]",
                    STOP_AWAIT_SECONDS, registryKey(domainId, moduleName));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            // 任务被取消抛 CancellationException 属预期
        }
        this.runningFuture = null;
        return true;
    }

    /**
     * 任务收尾手动逐个通知订阅者 onComplete（publisher 保持开启以备重跑复用 ——
     * {@code DeserializeOntologyRes#notifyBatchComplete} 同款，close 过的
     * SubmissionPublisher 无法再次 subscribe/submit）。
     */
    private void notifySubscribersComplete() {
        for (java.util.concurrent.Flow.Subscriber<? super WorkshopDraftItem> s : this.publisher.getSubscribers()) {
            try {
                s.onComplete();
            } catch (Throwable t) {
                logger.warn("notify workshop draft subscriber complete failed: {}", t.getMessage());
            }
        }
    }

    /**
     * 重跑前的清场：停止在跑任务 + 清空草稿条目 + 复位信号量
     * （publisher 不重建不关闭 —— 与 Infer 口径一致，旧订阅者由 publisher 的
     * subscriber 异常处理自然摘除）。
     */
    public void resetForRerun() {
        stop();
        synchronized (this.items) {
            this.items.clear();
        }
        this.complete = false;
        this.failed = false;
        this.errorMessage = null;
        this.artifact = null;
        this.startSignal.set(false);
    }

    /**
     * 最终落盘成功后注销（workshop 宿主 afterManipuldateProcess 末尾调用）
     */
    public void dispose() {
        stop();
        synchronized (this.items) {
            this.items.clear();
        }
        this.publisher.close();
        remove(this.domainId, this.moduleName);
    }

    /**
     * 仅供测试注入打桩 publisher 场景使用（生产勿调）
     */
    SubmissionPublisher<WorkshopDraftItem> getPublisherForTest() {
        return this.publisher;
    }
}
