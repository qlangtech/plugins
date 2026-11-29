package com.qlangtech.tis.plugin.ontology.impl.action;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.impl.XmlFile;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.storegetter.BaiscAssistStoreGetter;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.InputTextWidget;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * {@link ActionParamStoreGetter#getPluginStore} 的宿主级落盘/回读回归测试。
 *
 * <h3>这个 getter 为什么必须有测试</h3>
 * <ul>
 *   <li><b>pluginType 必须是宿主 {@link ActionParameters}</b>：写入方传的是宿主实例，
 *       {@code PluginStore.setPlugins} 会做 {@code pluginClass.isAssignableFrom} 校验，
 *       声明成元素类型 {@code ActionParameterConfig} 会直接抛
 *       「plugin must be type of …」——历史上真实炸过。这里用「宿主实例写进去不炸」钉住。</li>
 *   <li><b>getPluginStore 必须强制 persistence</b>：父类在 meta 非 update 且非 persistence 时
 *       返回 noSaveStore，其 {@code getPlugin()} 恒为 null，参数池会被静默读空
 *       （读侧 {@code loadParameters} 拿到的 meta 若漏带标记，就是这种静默失败）。</li>
 *   <li><b>写读路径必须命中同一个文件</b>：路径由 {@code getAssistRootDir}
 *       （{@code action-type/<subModule>}，subModule 自带 {@code .xml} 后缀）与
 *       Key 的 {@code getFileName()}（{@code pluginIdVal}）共同合成，任何一侧拼错
 *       都是「保存成功但读回来是空」，所以这里一路断言到磁盘再反序列化。</li>
 *   <li><b>宿主字段不能丢</b>：宿主级落盘的全部意义就在于
 *       {@code submitButton}/{@code successMessage} 随参数池一起持久化，
 *       若退化成只存元素列表它们会丢。</li>
 * </ul>
 *
 * <h3>运行前提</h3>
 * 走的是真实链路（{@code TIS.getPluginStore} → XStream 落盘），JDK17 下需要
 * {@code --add-opens java.base/java.lang=ALL-UNNAMED}，未就绪时整类跳过
 * （与 {@code TestActionRuleSetterPersistence} 口径一致）：
 * <pre>
 * mvn -o test -Dtest=TestActionParamStoreGetter \
 *     -DargLine="--add-opens java.base/java.lang=ALL-UNNAMED"
 * </pre>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @see ActionParamStoreGetter
 * @see ActionParameters#getActionParamsStore
 */
public class TestActionParamStoreGetter {

    /** 足够独特，避免碰到真实环境里的同名 domain / action */
    private static final String ONTOLOGY_DOMAIN_ID = "test_action_param_store_domain";
    private static final String ACTION_NAME = "test_action_param_store";

    private final ActionParamStoreGetter storeGetter = new ActionParamStoreGetter();
    private PartialSettedPluginContext pluginContext;

    @Before
    public void setUp() {
        boolean ready;
        try {
            TIS tis = TIS.get();
            // DescriptorExtensionList 是惰性的：真正的扩展扫描发生在 isEmpty() 上，
            // 必须在这里物化，否则扫描异常漏到 @Before 外会变成失败而非跳过
            // ActionParameters 经 OneStepOfMultiSteps 实现 Describable<OneStepOfMultiSteps>，
            // 泛型参数取基类（与 OneStepOfMultiSteps 的 Describable 声明一致）
            DescriptorExtensionList<OneStepOfMultiSteps, Descriptor<OneStepOfMultiSteps>> list =
                    tis == null ? null : tis.getDescriptorList(OneStepOfMultiSteps.class);
            ready = list != null && !list.isEmpty();
        } catch (Throwable t) {
            ready = false;
        }
        Assume.assumeTrue("当前环境未初始化 TIS（JDK17 下通常还缺 "
                + "--add-opens java.base/java.lang=ALL-UNNAMED），跳过本检查", ready);

        // 与生产链路（plugin_action 的 action 线程）一致：setPlugins 要用 IPluginContext
        this.pluginContext = new PartialSettedPluginContext();
        DefaultContext context = new DefaultContext();
        UploadPluginMeta.putPluginMeta(context, paramMeta().getDelegate());
        pluginContext.setContext(context);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        // thread-local 不清会污染同 JVM 的其他测试（surefire 默认复用 fork）
        IPluginContext.setPluginContext(null);
        FileUtils.deleteQuietly(OntologyDomain.getActionDir(ONTOLOGY_DOMAIN_ID));
    }

    // ===================================================================
    //  1. 宿主实例写入 + 读回（round-trip）
    // ===================================================================

    /**
     * 宿主 {@link ActionParameters} 实例经本 getter 写入、再读回。
     *
     * <p>两条静默失败通道都在这条断言链上：
     * pluginType 声明错（{@code ActionParameterConfig}）在写入的
     * {@code isAssignableFrom} 校验处炸；落盘/读回路径不一致则表现为读回 null。
     */
    @Test
    public void testHostInstanceRoundTripThroughSameMeta() {
        ActionParameters host = parametersInstance("orderId", "订单编号");

        IPluginStore<ActionParameters> store = storeGetter.getPluginStore(paramMeta(), subModule());
        store.setPlugins(pluginContext, Optional.empty(),
                Collections.singletonList(new Descriptor.ParseDescribable<>(host)), false);

        // 写入动作本身已经证明 pluginType 校验没炸（宿主实例通过 isAssignableFrom）

        // 清掉进程内缓存：getPlugin() 命中缓存会返回刚 setPlugins 的同一个对象，
        // 文件写坏了也发现不了
        store.cleanPlugins();
        ActionParameters reloaded = storeGetter.getPluginStore(paramMeta(), subModule()).getPlugin();

        Assert.assertNotNull("落盘后必须能读回宿主实例（读回 null 说明路径没命中同一个文件）", reloaded);
        Assert.assertEquals("参数行数应保持", 1, reloaded.getParameters().size());
        Assert.assertEquals("参数 identity 应 round-trip",
                "orderId", reloaded.getParameters().get(0).identityValue());
    }

    /**
     * 经生产读侧入口 {@link ActionParameters#loadParameters} 读回 —— 它走的是
     * {@code getActionParamsStore} 里「params/ + actionName + .xml」的 subModule 拼接，
     * 本测试从写入（模拟 {@code ActionParameters.save} 的 setPlugins 调用）到读取
     * 全程不自己拼路径，读写两侧的拼接逻辑一旦漂移这里就红。
     */
    @Test
    public void testProductionReadPathLoadParametersRoundTrips() {
        ActionParameters host = parametersInstance("p1", "参数1");
        IPluginStore<ActionParameters> store = storeGetter.getPluginStore(paramMeta(), subModule());
        store.setPlugins(pluginContext, Optional.empty(),
                Collections.singletonList(new Descriptor.ParseDescribable<>(host)), false);
        store.cleanPlugins();

        ActionParameters reloaded = ActionParameters.loadParameters(paramMeta());
        Assert.assertNotNull("loadParameters 必须读到刚落盘的参数池", reloaded);
        Assert.assertEquals("p1", reloaded.getParameters().get(0).identityValue());
    }

    /**
     * 落盘必须是 {@code params/<actionName>.xml} <b>单层</b>文件——不再接受双层嵌套。
     *
     * <p>历史缺陷：调用方曾把「{@code params/<actionName>.xml}」（自带后缀）整个塞进
     * subModule，而 store 内部 {@code Key.getStoreFile()} 又会 {@code getPluginFileName()}
     * 补一次 {@code .xml}，落成 {@code params/<actionName>.xml/<actionName>.xml} 双层目录
     * 嵌套。读写共用同一错误路径时 round-trip 照样成立，但 {@code loadAll} 枚举
     * {@code params/} 目录看不到文件、lastModified 时间戳也写进内层目录，静默偏离
     * 同族 store（如 {@code form/<actionName>.groovy}）的落盘形态。
     *
     * <p>所以这里用<b>精确相对路径</b>断言而非 {@code endsWith}（后者对双层也真）：
     * 父级必须是普通目录、目标必须是文件。
     */
    @Test
    public void testPersistedUnderActionTypeParamsNamespace() {
        IPluginStore<ActionParameters> store = storeGetter.getPluginStore(paramMeta(), subModule());
        store.setPlugins(pluginContext, Optional.empty(),
                Collections.singletonList(new Descriptor.ParseDescribable<>(parametersInstance("p1", "参数1"))), false);

        File target = store.getTargetFile().getFile();
        Assert.assertTrue("落盘文件应存在：" + target.getAbsolutePath(), target.isFile());

        File paramsDir = new File(OntologyDomain.getActionDir(ONTOLOGY_DOMAIN_ID),
                ActionParameterConfig.KEY_ONTOLOGY_ACTION_PARAMS);
        File expected = new File(paramsDir, Descriptor.getPluginFileName(ACTION_NAME));
        Assert.assertEquals("落盘必须是 params/<actionName>.xml 单层文件（双层嵌套即回归历史缺陷）",
                expected.getAbsolutePath(), target.getAbsolutePath());
        Assert.assertTrue("落盘文件应存在：" + expected.getAbsolutePath(), expected.isFile());
    }

    /**
     * subModule 的语义是<b>目录</b>（{@code getAssistRootDir} 把它当子目录拼，文件名由
     * store 内部 {@code Key.getFileName()} 从 {@code pluginIdVal} 推导并补 {@code .xml}）。
     * 若调用方把带 {@code .xml} 的「文件」当 subModule 传入，双层嵌套立刻复发——
     * 用和 {@link #testPersistedUnderActionTypeParamsNamespace} 同一套精确路径断言
     * 钉住新拼接形态。
     */
    @Test
    public void testParamsDirNameOnlyAsSubModuleYieldsSingleLayerFile() {
        OntologyPluginMeta meta = paramMeta();
        IPluginStore<ActionParameters> store = storeGetter.getPluginStore(meta,
                Optional.of(ActionParameterConfig.KEY_ONTOLOGY_ACTION_PARAMS));

        File target = store.getTargetFile().getFile();
        Assert.assertFalse("目录语义的 subModule 不应自己带 .xml 后缀（否则与 Key 内部补后缀叠加）",
                ActionParameterConfig.KEY_ONTOLOGY_ACTION_PARAMS.endsWith(XmlFile.KEY_XML_DOT_EXTENSION));
        File paramsDir = new File(OntologyDomain.getActionDir(ONTOLOGY_DOMAIN_ID),
                ActionParameterConfig.KEY_ONTOLOGY_ACTION_PARAMS);
        Assert.assertEquals("合成结果必须是 params/<actionName>.xml 单层文件",
                new File(paramsDir, Descriptor.getPluginFileName(ACTION_NAME)).getAbsolutePath(),
                target.getAbsolutePath());
    }

    /**
     * {@code submitButton} 定制文案必须随宿主一起 round-trip。
     *
     * <p>宿主级落盘的核心动机：若 store 的 pluginType 退化成元素类型、只持久化元素列表，
     * 这两个字段就丢了。元素行能存下来不代表宿主字段也存下来了，所以要单独断言。
     */
    @Test
    public void testHostLevelFieldsSurviveRoundTrip() {
        ActionParameters host = parametersInstance("p1", "参数1");
        DefaultCustomizeContent customize = new DefaultCustomizeContent();
        customize.content = "立即创建";
        host.submitButton = customize;

        IPluginStore<ActionParameters> store = storeGetter.getPluginStore(paramMeta(), subModule());
        store.setPlugins(pluginContext, Optional.empty(),
                Collections.singletonList(new Descriptor.ParseDescribable<>(host)), false);
        store.cleanPlugins();

        ActionParameters reloaded = storeGetter.getPluginStore(paramMeta(), subModule()).getPlugin();
        Assert.assertNotNull(reloaded);
        Assert.assertTrue("submitButton 应还原成定制子类，实际：" + reloaded.submitButton,
                reloaded.submitButton instanceof DefaultCustomizeContent);
        Assert.assertEquals("定制文案应 round-trip",
                "立即创建", ((DefaultCustomizeContent) reloaded.submitButton).content);
    }

    // ===================================================================
    //  2. 强制 persistence：不带标记的 meta 也必须拿到真实 store
    // ===================================================================

    /**
     * meta 没带 {@code persistence} 标记（isUpdate 也为假）时，本 getter 的 override
     * 必须仍返回真实 store——父类原实现会返回 noSaveStore，其 {@code getPlugin()}
     * 恒为 null，读侧会把参数池静默读空。
     *
     * <p>对照组 {@code testNoPersistenceMarkerFallsToNoSaveStoreWithoutOverride}
     * 证明的是「没有 override 时确实会拿到 noSaveStore」，两相对照才钉得住
     * 「override 是必要的」而不是碰巧没走 noSaveStore 分支。
     */
    @Test
    public void testPersistenceForcedEvenWithoutMarker() {
        OntologyPluginMeta metaWithoutMarker = OntologyPluginMeta
                .create(Ontology.OntologyEnum.Action, ONTOLOGY_DOMAIN_ID)
                .setPluginIdVal(ACTION_NAME);
        Assert.assertFalse("前置条件：meta 不应带 persistence 标记", metaWithoutMarker.shallPersistence());
        Assert.assertFalse("前置条件：meta 不应是 update", metaWithoutMarker.isUpdate());

        ActionParameters host = parametersInstance("p1", "参数1");
        IPluginStore<ActionParameters> store = storeGetter.getPluginStore(metaWithoutMarker, subModule());
        Assert.assertFalse("不能返回 noSaveStore（其 getPlugin 恒为 null，参数池会被静默读空）",
                store instanceof IPluginStore.AdapterPluginStore);

        store.setPlugins(pluginContext, Optional.empty(),
                Collections.singletonList(new Descriptor.ParseDescribable<>(host)), false);
        store.cleanPlugins();

        Assert.assertNotNull("不带标记的 meta 读回也必须拿到实例",
                storeGetter.getPluginStore(metaWithoutMarker, subModule()).getPlugin());
    }

    /**
     * 对照组：父类原行为——meta 不带 update/persistence 标记时返回 noSaveStore。
     * 若某天父类行为或 override 语义变化，这条红能指出对照前提已经不成立。
     */
    @Test
    public void testNoPersistenceMarkerFallsToNoSaveStoreWithoutOverride() {
        OntologyPluginMeta metaWithoutMarker = OntologyPluginMeta
                .create(Ontology.OntologyEnum.Action, ONTOLOGY_DOMAIN_ID)
                .setPluginIdVal(ACTION_NAME);
        IPluginStore<ActionParameters> store = bareGetter().getPluginStore(metaWithoutMarker, subModule());
        Assert.assertTrue("父类原实现（无 override）应落到 noSaveStore",
                store instanceof IPluginStore.AdapterPluginStore);
        Assert.assertNull("noSaveStore 的 getPlugin 恒为 null（这正是 override 要修复的问题）",
                store.getPlugin());
    }

    /**
     * 对照组用的裸 getter：只覆写 pluginType 与目录委托，不做 setPersistence 强制，
     * 用以复现 {@link ActionParamStoreGetter} 覆写之前父类的落点。
     */
    private static BaiscAssistStoreGetter<ActionParameters> bareGetter() {
        return new BaiscAssistStoreGetter<>() {
            @Override
            protected Class<ActionParameters> getPluginType() {
                return ActionParameters.class;
            }

            @Override
            public File getAssistRootDir(String ontologyName, Optional<String> subModule) {
                // 与 ActionParamStoreGetter 同一套目录委托；本对照组在 persistence
                // 分支之前就返回，不会真正触达目录
                return Ontology.OntologyEnum.Action.storeKeyGetter
                        .getAssistRootDir(ontologyName, subModule);
            }
        };
    }

    // ===================================================================
    //  辅助
    // ===================================================================

    private static OntologyPluginMeta paramMeta() {
        return OntologyPluginMeta.create(Ontology.OntologyEnum.Action, ONTOLOGY_DOMAIN_ID)
                .setPluginIdVal(ACTION_NAME)
                .setPersistence();
    }

    /** 与修复后 {@code ActionParameters#getActionParamsStore} 逐字相同的 subModule（目录语义，不带文件名/后缀） */
    private static Optional<String> subModule() {
        return Optional.of(ActionParameterConfig.KEY_ONTOLOGY_ACTION_PARAMS);
    }

    private static ActionParameters parametersInstance(String parameterId, String displayName) {
        ActionParameters host = new ActionParameters();
        List<ActionParameterConfig> parameters = new ArrayList<>();
        parameters.add(parameterRow(parameterId, displayName));
        host.parameters = parameters;
        host.submitButton = new NoneCustomizeContent();
        host.successMessage = new NoneCustomizeContent();
        host.displayConfig = new DisplayConfigOff();
        return host;
    }

    private static ActionParameterConfig parameterRow(String parameterId, String displayName) {
        ActionParameterConfig config = new ActionParameterConfig();
        config.parameterId = parameterId;
        config.displayName = displayName;
        config.order = 0;
        PrimitiveDataType dataType = new PrimitiveDataType();
        dataType.required = true;
        dataType.widgetType = new InputTextWidget();
        config.dataType = dataType;
        return config;
    }
}
