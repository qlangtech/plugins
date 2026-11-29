package com.qlangtech.tis.plugin.ontology.impl.domain;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.ds.DBIdentity;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.OntologyUtils;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.util.Collections;
import java.util.Optional;

/**
 * {@link DefaultOntologyDomain.DefaultDesc#validateName} 的「域重名拦截」回归测试。
 *
 * <h3>这条分支为什么必须有测试</h3>
 * {@code validateName} 是域创建表单 name 字段唯一的重名闸门，两条失败模式都是「不报错就以为成功」型：
 * <ul>
 *   <li>读：{@link OntologyDomain#load(String, boolean)} 走
 *       {@code ONTOLOGY_DOMAIN.getPluginStore} → {@code TIS.getPluginStore(Key)}，
 *       Key 的 keyVal 是域名本身，落盘位置是
 *       {@code TIS.pluginCfgRoot/ontology-domain/<domain>/OntologyDomain.xml}。
 *       查重和「实际落盘位置」必须用同一把 Key，两边一旦漂移，重名校验就形同虚设。</li>
 *   <li>判：只有 {@code !pluginMeta.isUpdate()} 且磁盘上已有同名域才拦截 ——
 *       {@code isUpdate()} 取的是 extraParam {@code update}（{@link DBIdentity#KEY_UPDATE}），
 *       生产链路由 {@code ManipuldateUtils} 在保存前回填。测试必须模拟
 *       「create 流程遇重名拦截 / update 流程放行 / create 流程全新名字放行」三种真实输入形态。</li>
 * </ul>
 *
 * <h3>运行前提</h3>
 * 走的全是真实链路（Context meta → {@code TIS.getPluginStore} → XStream 落盘），依赖 TIS 运行期；
 * JDK17 下需要 {@code --add-opens java.base/java.lang=ALL-UNNAMED}，未就绪时整类跳过
 * （与 {@code TestActionRuleSetterPersistence} 口径一致）：
 * <pre>
 * mvn -o test -Dtest=TestDefaultOntologyDomainNameValidate \
 *     -DargLine="--add-opens java.base/java.lang=ALL-UNNAMED"
 * </pre>
 * 落盘位置由 {@code data.dir} 决定没法改道临时目录，结束时删掉测试 domain 目录兜底。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/27
 * @see DefaultOntologyDomain.DefaultDesc#validateName(IFieldErrorHandler, Context, String, String)
 * @see com.qlangtech.tis.plugin.ds.manipulate.ManipuldateUtils （生产链路回填 update extraParam 的位置）
 */
public class TestDefaultOntologyDomainNameValidate {

    /** 足够独特，避免碰到真实环境里的同名 domain */
    private static final String DOMAIN_NAME = "test_domain_validate_dedup";
    /** 与生产表单一致的 name 字段 id（{@code OntologyDomain.name} 的 @FormField 声明） */
    private static final String FIELD_NAME = OntologyDomain.FIELD_NAME;

    private PartialSettedPluginContext pluginContext;

    @Before
    public void setUp() {
        boolean ready;
        try {
            TIS tis = TIS.get();
            // DescriptorExtensionList 是惰性的：真正的扩展扫描发生在 isEmpty() 上，
            // 必须在这里物化，否则扫描异常漏到 @Before 外会变成失败而非跳过
            DescriptorExtensionList<OntologyDomain, Descriptor<OntologyDomain>> list =
                    tis == null ? null : tis.getDescriptorList(OntologyDomain.class);
            ready = list != null && !list.isEmpty();
        } catch (Throwable t) {
            ready = false;
        }
        Assume.assumeTrue("当前环境未初始化 TIS（JDK17 下通常还缺 "
                + "--add-opens java.base/java.lang=ALL-UNNAMED），跳过本检查", ready);

        // validateName 自身不取线程上下文，但 seed 阶段的 setPlugins 链路会用到；
        // 生产路径（plugin_action 的 action 线程）本来就铺了这些，这里保持同构
        this.pluginContext = new PartialSettedPluginContext();
        DefaultContext context = new DefaultContext();
        UploadPluginMeta.putPluginMeta(context, meta(true));
        pluginContext.setContext(context);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        // thread-local 不清会污染同 JVM 的其他测试（surefire 默认复用 fork）
        IPluginContext.setPluginContext(null);
        FileUtils.deleteQuietly(OntologyDomain.getOntologyDomainDir(DOMAIN_NAME));
        // store 实例按 Key 缓存在 TIS.collectionPluginStore 里，清掉内存态，
        // 避免残留的 loaded 标记让后续用例读到已删除的文件内容
        OntologyDomain.load(DOMAIN_NAME, false).getValue().cleanPlugins();
    }

    // ===================================================================
    //  1. create 流程 + 磁盘已有同名域 → 拦截并报重名错误
    // ===================================================================

    @Test
    public void testCreateProcessRejectsDuplicateDomainName() {
        seedDomain();

        Context context = contextWithMeta(false);
        IFieldErrorHandler msgHandler = Mockito.mock(IFieldErrorHandler.class);
        boolean passed = new DefaultOntologyDomain.DefaultDesc()
                .validateName(msgHandler, context, FIELD_NAME, DOMAIN_NAME);

        Assert.assertFalse("创建流程下磁盘已有同名域必须校验失败", passed);
        Mockito.verify(msgHandler).addFieldError(Mockito.same(context)
                , Mockito.eq(FIELD_NAME), Mockito.eq(OntologyUtils.createDuplicateError(DOMAIN_NAME)));
    }

    // ===================================================================
    //  2. update 流程 + 磁盘已有同名域 → 放行（编辑保存自己的场景）
    // ===================================================================

    @Test
    public void testUpdateProcessAllowsExistingDomainName() {
        seedDomain();

        IFieldErrorHandler msgHandler = Mockito.mock(IFieldErrorHandler.class);
        boolean passed = new DefaultOntologyDomain.DefaultDesc()
                .validateName(msgHandler, contextWithMeta(true), FIELD_NAME, DOMAIN_NAME);

        Assert.assertTrue("update 流程（编辑自身）重名必须放行", passed);
        Mockito.verify(msgHandler, Mockito.never())
                .addFieldError(Mockito.any(Context.class), Mockito.any(String.class), Mockito.any(String.class));
    }

    // ===================================================================
    //  3. create 流程 + 全新名字 → 放行
    // ===================================================================

    @Test
    public void testCreateProcessAllowsFreshDomainName() {
        // 前置条件：测试域名对应的目录不存在（@After 兜底删除，正常情况下这里一定是干净的）
        Assert.assertNull("前置条件：同名域不应已落盘",
                OntologyDomain.load(DOMAIN_NAME, false).getKey());

        IFieldErrorHandler msgHandler = Mockito.mock(IFieldErrorHandler.class);
        boolean passed = new DefaultOntologyDomain.DefaultDesc()
                .validateName(msgHandler, contextWithMeta(false), FIELD_NAME, DOMAIN_NAME);

        Assert.assertTrue("创建流程下全新名字必须放行", passed);
        Mockito.verify(msgHandler, Mockito.never())
                .addFieldError(Mockito.any(Context.class), Mockito.any(String.class), Mockito.any(String.class));
    }

    // ===================================================================
    //  4. Context 未铺 plugin meta → 快速失败（生产链路一定铺了，缺了是调用方 bug）
    // ===================================================================

    @Test
    public void testMissingPluginMetaInContextBlowsFast() {
        try {
            new DefaultOntologyDomain.DefaultDesc()
                    .validateName(Mockito.mock(IFieldErrorHandler.class)
                            , new DefaultContext(), FIELD_NAME, DOMAIN_NAME);
            Assert.fail("Context 里没有铺 UploadPluginMeta 应当抛 NPE 快速失败，而不是静默放行");
        } catch (NullPointerException e) {
            // expected
        }
    }

    // ===================================================================
    //  辅助
    // ===================================================================

    /**
     * 落盘一个最小形态的域实例（defaultDomain=false：避免触发
     * {@link OntologyDomain#beforeSaved} 里「互斥默认域」对全量域列表的遍历回写）。
     *
     * <p>必须 {@code cleanPlugins()}：{@code getPlugin()} 命中进程内缓存时返回的是
     * 刚才 setPlugins 塞进去的<b>同一个对象</b>，那样「前置条件：已落盘」的断言
     * 就证明不了真的写过盘，{@code validateName} 里的查重也可能在测缓存而不是测磁盘。
     */
    private void seedDomain() {
        IPluginStore<OntologyDomain> store = OntologyDomain.load(DOMAIN_NAME, false).getValue();
        DefaultOntologyDomain domain = new DefaultOntologyDomain();
        domain.name = DOMAIN_NAME;
        domain.defaultDomain = false;
        store.setPlugins(this.pluginContext, Optional.empty(),
                Collections.singletonList(new Descriptor.ParseDescribable<>(domain)), false);
        store.cleanPlugins();
        Assert.assertNotNull("seed 之后必须能从磁盘读回 domain：" + domainFile().getAbsolutePath(),
                OntologyDomain.load(DOMAIN_NAME, false).getKey());
    }

    /** validateName 的 Context 参数：铺好对应模式的 plugin meta（create / update） */
    private Context contextWithMeta(boolean update) {
        DefaultContext context = new DefaultContext();
        UploadPluginMeta.putPluginMeta(context, meta(update));
        return context;
    }

    /**
     * 与 {@code UploadPluginMeta.create(IPluginEnum)} 同构：identity:require，
     * 再按场景补 create / update extraParam（{@code isUpdate()} 读的就是这两个键之一）。
     */
    private static UploadPluginMeta meta(boolean update) {
        UploadPluginMeta meta = UploadPluginMeta.create(OntologyDomain.ONTOLOGY_DOMAIN);
        return meta.putExtraParams(update ? DBIdentity.KEY_UPDATE : DBIdentity.KEY_CREATE
                , Boolean.TRUE.toString());
    }

    private static File domainFile() {
        return OntologyDomain.getStoreKey(DOMAIN_NAME, OntologyDomain.ONTOLOGY_DOMAIN.extensionPoint)
                .getStoreXmlFile().getFile();
    }
}
