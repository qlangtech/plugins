package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.DraftArtifact;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * step-22：{@link WorkshopDraftRegistry} 生命周期测试。
 *
 * <p>锚点（照 DeserializeOntologyRes 口径）：
 * <ul>
 *   <li>CAS 启动闸 —— 任务未结束时二次 startDraft 返回 false（不重复起任务）；</li>
 *   <li>逐实例条目经 addDraftItem 留底 + findById 可查；</li>
 *   <li>完成后再订阅 → 立即 onComplete（不挂起）；</li>
 *   <li>{@code resetForRerun} 清场后可重新启动；</li>
 *   <li>无 lastRequest 时 {@code restart} 返回 false；</li>
 *   <li>{@code dispose} 注销注册器；</li>
 *   <li>失败路径 —— generateDraft 抛异常 → failed=true + errorMessage 可读 + 订阅收口。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class TestWorkshopDraftRegistry {

    private static final String DOMAIN = "draft_registry_domain";
    private static final String MODULE = "draft_registry_module";

    private PartialSettedPluginContext pluginContext;

    @Before
    public void setUp() {
        this.pluginContext = new PartialSettedPluginContext();
        pluginContext.setContext(new DefaultContext());
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        WorkshopDraftRegistry.remove(DOMAIN, MODULE);
        IPluginContext.setPluginContext(null);
    }

    /** 打桩 generator：向 sink 推 N 个条目后返回（同步快任务，便于断言终态） */
    private WorkshopAIGenerator stubGenerator(WorkshopDraftItem... items) {
        return newStubGenerator(null, null, items);
    }

    private WorkshopAIGenerator newStubGenerator(RuntimeException failure, Runnable onEnter,
                                                 WorkshopDraftItem... items) {
        LLMProvider mockProvider = org.mockito.Mockito.mock(LLMProvider.class);
        org.mockito.Mockito.when(mockProvider.isAvailable()).thenReturn(true);
        return new WorkshopAIGenerator(mockProvider,
                org.mockito.Mockito.mock(PromptBuilder.class),
                org.mockito.Mockito.mock(ToolHandler.class),
                org.mockito.Mockito.mock(ComponentSchemaRegistry.class)) {
            @Override
            public DraftArtifact generateDraft(GenerateRequest req, ProgressCallback cb,
                                               java.util.function.Consumer<WorkshopDraftItem> itemSink) {
                Assert.assertNotNull("异步任务线程应已铺 IPluginContext ThreadLocal",
                        IPluginContext.getThreadLocalInstance());
                if (onEnter != null) {
                    onEnter.run();
                }
                for (WorkshopDraftItem item : items) {
                    itemSink.accept(item);
                }
                if (failure != null) {
                    throw failure;
                }
                return new com.qlangtech.tis.plugin.ontology.workshop.ai.model.DraftArtifact( //
                        new com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch(
                                List.of(), List.of(), List.of()), //
                        new com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage(), //
                        List.of(), java.util.Map.of());
            }
        };
    }

    private static WorkshopDraftItem item(int id, WorkshopDraftItem.DraftKind kind, String name) {
        return new WorkshopDraftItem(id, kind, name, "", List.of(), List.of());
    }

    private static GenerateRequest request() {
        return new GenerateRequest(DOMAIN, MODULE, "需求", "");
    }

    private static void awaitComplete(WorkshopDraftRegistry registry) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!registry.isComplete() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
    }

    // ──────────────────── 1. 启动 + 条目留底 + 完成态 ────────────────────

    @Test
    public void testStartCollectItemsAndComplete() throws Exception {
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        boolean started = registry.startDraft(request(), stubGenerator( //
                item(1, WorkshopDraftItem.DraftKind.variable, "v1"), //
                item(2, WorkshopDraftItem.DraftKind.widget, "w1")), null);
        Assert.assertTrue("首次启动应成功", started);
        awaitComplete(registry);

        Assert.assertTrue(registry.isComplete());
        Assert.assertFalse(registry.isFailed());
        Assert.assertNotNull("完成后 artifact 应就位", registry.getArtifact());
        Assert.assertEquals(2, registry.getItems().size());
        Assert.assertEquals("v1", registry.findById(1).getName());
        Assert.assertEquals("w1", registry.findById(2).getName());
    }

    // ──────────────────── 2. CAS：任务在跑时二次启动被拒 ────────────────────

    @Test
    public void testConcurrentStartRejectedByCAS() throws Exception {
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch entered = new CountDownLatch(1);
        WorkshopAIGenerator slowGenerator = newStubGenerator(null, () -> {
            entered.countDown();
            try {
                gate.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        Assert.assertTrue(registry.startDraft(request(), slowGenerator, null));
        Assert.assertTrue("等待慢任务进入", entered.await(5, TimeUnit.SECONDS));

        Assert.assertFalse("任务未结束时二次启动应被 CAS 拒绝", registry.startDraft(request(), stubGenerator(), null));

        gate.countDown();
        awaitComplete(registry);
        Assert.assertTrue(registry.isComplete());
    }

    // ──────────────────── 3. 完成后再订阅 → 立即 onComplete ────────────────────

    @Test
    public void testSubscribeAfterCompleteNotifiesImmediately() throws Exception {
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        registry.startDraft(request(), stubGenerator(item(1, WorkshopDraftItem.DraftKind.variable, "v1")), null);
        awaitComplete(registry);

        CountDownLatch completed = new CountDownLatch(1);
        AtomicInteger received = new AtomicInteger(0);
        registry.subscribe(new java.util.concurrent.Flow.Subscriber<WorkshopDraftItem>() {
            @Override
            public void onSubscribe(java.util.concurrent.Flow.Subscription s) {
                s.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(WorkshopDraftItem item) {
                received.incrementAndGet();
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
                completed.countDown();
            }
        });
        Assert.assertTrue("完成态订阅应立即收 onComplete", completed.await(2, TimeUnit.SECONDS));
        Assert.assertEquals("不重放历史条目（首屏数据走 appendExternalJsonProp 载荷）",
                0, received.get());
    }

    // ──────────────────── 3.5 晚到的订阅者收到存量条目重放 ────────────────────

    @Test
    public void testLateSubscriberReceivesReplayOfExistingItems() {
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        // 手工制造「已有存量、未完成」状态（生成未启动，complete=false）
        registry.addDraftItem(item(1, WorkshopDraftItem.DraftKind.variable, "v1"));
        registry.addDraftItem(item(2, WorkshopDraftItem.DraftKind.widget, "w1"));

        List<WorkshopDraftItem> received = new java.util.concurrent.CopyOnWriteArrayList<>();
        CountDownLatch replayed = new CountDownLatch(2);
        registry.subscribe(new java.util.concurrent.Flow.Subscriber<WorkshopDraftItem>() {
            @Override
            public void onSubscribe(java.util.concurrent.Flow.Subscription s) {
                s.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(WorkshopDraftItem itm) {
                received.add(itm);
                replayed.countDown();
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
            }
        });
        try {
            Assert.assertTrue("存量条目应重放给晚到的订阅者", replayed.await(2, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            Assert.fail("interrupted while waiting replay");
        }
        Assert.assertEquals(java.util.List.of("v1", "w1"),
                received.stream().map(WorkshopDraftItem::getName).collect(java.util.stream.Collectors.toList()));
    }

    // ──────────────────── 4. resetForRerun 清场后可重启 ────────────────────

    @Test
    public void testResetForRerunAllowsRestart() throws Exception {
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        registry.startDraft(request(), stubGenerator(item(1, WorkshopDraftItem.DraftKind.variable, "v1")), null);
        awaitComplete(registry);
        Assert.assertEquals(1, registry.getItems().size());

        registry.resetForRerun();
        Assert.assertEquals("清场后条目应为空", 0, registry.getItems().size());
        Assert.assertFalse(registry.isComplete());

        Assert.assertTrue("清场后应能重新启动", registry.startDraft(request(), //
                stubGenerator(item(1, WorkshopDraftItem.DraftKind.variable, "v2"),
                        item(2, WorkshopDraftItem.DraftKind.widget, "w2")), null));
        awaitComplete(registry);
        Assert.assertEquals(2, registry.getItems().size());
    }

    // ──────────────────── 5. restart：无历史参数 false / 有历史参数重启 ────────────────────

    @Test
    public void testRestartWithoutLastRequestReturnsFalse() {
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        Assert.assertFalse("未 startDraft 过时 restart 应拒绝", registry.restart());
    }

    @Test
    public void testRestartRerunsGeneration() throws Exception {
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        GenerateRequest req = request();
        registry.startDraft(req, stubGenerator(item(1, WorkshopDraftItem.DraftKind.variable, "v1")), null);
        awaitComplete(registry);

        Assert.assertTrue(registry.restart());
        awaitComplete(registry);
        Assert.assertTrue(registry.isComplete());
        Assert.assertFalse(registry.isFailed());
    }

    // ──────────────────── 6. 失败路径 ────────────────────

    @Test
    public void testFailureMarksFailedWithReadableMessage() throws Exception {
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        registry.startDraft(request(), newStubGenerator(
                new GenerationException("选型失败：无可选组件"), null), null);
        awaitComplete(registry);

        Assert.assertTrue(registry.isComplete());
        Assert.assertTrue(registry.isFailed());
        Assert.assertEquals("选型失败：无可选组件", registry.getErrorMessage());
        Assert.assertNull("失败时不应有 artifact", registry.getArtifact());
    }

    // ──────────────────── 7. dispose 注销 ────────────────────

    @Test
    public void testDisposeRemovesRegistry() throws Exception {
        WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.get(DOMAIN, MODULE, true);
        registry.startDraft(request(), stubGenerator(), null);
        awaitComplete(registry);

        registry.dispose();
        Assert.assertNull("dispose 后注册器应注销", WorkshopDraftRegistry.get(DOMAIN, MODULE, false));
    }

    // ──────────────────── 8. findActiveByDomain ────────────────────

    @Test
    public void testFindActiveByDomain() throws Exception {
        Assert.assertNull("无注册器时返回 null", WorkshopDraftRegistry.findActiveByDomain(DOMAIN));

        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        Assert.assertSame(registry, WorkshopDraftRegistry.findActiveByDomain(DOMAIN));
    }

    // ──────────────────── 9. worker 上下文携带合成 meta（回归）────────────────────
    // 真实环境草稿生成两连败链：先 "ActionContext.getContext() can not be null"，绑请求
    // 上下文也不够 —— creator（WidgetOptionHelper.createVariableCreator）与选项供给
    // （loadCurrentModuleVariables）都经 OntologyPluginMeta.createPluginMeta() 无参版读
    // KEY_PLUGIN_META，并要求 meta 携带 domain+workshop（KEY_WORKSHOP）双参数，而向导
    // Step2 提交的域级 manipulate meta 不带 workshop（模块名本次向导里才确定）。修复后
    // worker 上下文必须是 GenerateRequest 形状的合成 meta。本用例走生产同款无参入口断言。

    @Test
    public void testWorkerContextCarriesGenerateMeta() throws Exception {
        final AtomicReference<String> propagatedDomain = new AtomicReference<>();
        final AtomicReference<String> propagatedWorkshop = new AtomicReference<>();
        final AtomicReference<Throwable> workerFailure = new AtomicReference<>();
        WorkshopAIGenerator assertingGenerator = newStubGenerator(null, () -> {
            try {
                OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(); // 生产崩溃入口（无参）
                propagatedDomain.set(meta.getDomain());
                propagatedWorkshop.set(meta.getDelegate().getExtraParam(OntologyDomain.KEY_WORKSHOP));
            } catch (Throwable t) {
                workerFailure.set(t);
            }
        }, item(1, WorkshopDraftItem.DraftKind.variable, "v1"));

        WorkshopDraftRegistry registry = WorkshopDraftRegistry.getOrCreate(DOMAIN, MODULE);
        Assert.assertTrue(registry.startDraft(request(), assertingGenerator, null));
        awaitComplete(registry);

        Assert.assertNull("worker 内断言不应失败: " + workerFailure.get(), workerFailure.get());
        Assert.assertFalse("草稿不应失败: " + registry.getErrorMessage(), registry.isFailed());
        Assert.assertEquals("creator 读到的应是本体域 id", DOMAIN, propagatedDomain.get());
        Assert.assertEquals("creator 读到的应是模块名", MODULE, propagatedWorkshop.get());
    }
}
