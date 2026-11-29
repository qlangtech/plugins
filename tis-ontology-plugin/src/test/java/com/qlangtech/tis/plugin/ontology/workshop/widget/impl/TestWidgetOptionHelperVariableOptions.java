package com.qlangtech.tis.plugin.ontology.workshop.widget.impl;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.ds.DBIdentity;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.OntologyValueType;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ExternalInputConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.TimeSeriesSetVariable;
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
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;

/**
 * {@link WidgetOptionHelper} 三个变量绑定 FieldRefConfig 供给方的回归测试。
 *
 * <p>本测试钉住的核心契约（来自前端联调缺陷：变量「配置」hyperlink 打开的创建页
 * 必须按<b>覆盖（新建/编辑）</b>模式提交，绝不能以追加模式写坏存量变量）：
 * <ol>
 *   <li><b>候选插件必须 append=false</b> —— {@code createVariableCreator} 用四参
 *       {@code CandidatePlugin(displayName, targetItemDesc, hetero, append)} 构造，
 *       {@code append} 恒为 {@code false}。若有人改回三参构造（append 默认 true），
 *       Java 侧编译期毫无提示，只有靠这里的线格式 roundtrip 断言兜住。</li>
 *   <li><b>候选插件的 extraParam 必须含 {@code update=false}</b> —— creator 构建时向
 *       {@link com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta} 的 delegate 写入
 *       {@link DBIdentity#KEY_UPDATE}=false 再经 {@code serialExtraParams()} 整体序列化，
 *       前端据此按「新建」提交。断言走「反序列化回来再取值」而不是裸字符串 grep，
 *       避免 {@code update} 作为其它键值子串时的误判。</li>
 * </ol>
 *
 * <p>覆盖三个供给方：{@code getObjectSetSourceVariableOptions()}（仅
 * {@link ObjectSetDefinitionConfig} 定义方式的 OBJECT_SET 变量）、
 * {@code getObjectSetVariableOptions()}（全部 OBJECT_SET 变量）、
 * {@code getTimeSeriesSetVariableOptions()}（TIME_SERIES_SET 变量）。
 *
 * <p>creator 构建依赖 TIS 运行期（{@code TIS.get().getDescriptorList(WorkshopVariable.class)}
 * 扫描变量插件族），环境不具备时整条跳过：
 * <pre>
 * mvn -o test -Dtest=TestWidgetOptionHelperVariableOptions \
 *     -pl tis-ontology-plugin -am -Dappname=tis-ontology-plugin
 * </pre>
 * （模块 pom 的 argLine 已带 {@code --add-opens java.base/java.lang=ALL-UNNAMED}。）
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/29
 */
public class TestWidgetOptionHelperVariableOptions {

    /**
     * 候选插件构建走 {@code OntologyPluginMeta.createPluginMeta()}：对 domain / workshop
     * 两个 extraParam 都有 isEmpty 校验，缺任一个直接 IllegalStateException。
     */
    private static final String PLUGIN_META_TOKEN = "widget:require";

    /** domain / module 每次运行全新生成 —— PluginStore 以文件绝对路径为键做进程级缓存，复用名字会串味 */
    private final String domain = "wh_opt_helper_domain_" + UUID.randomUUID().toString().replace("-", "");
    private final String moduleName = "wh_opt_helper_module_" + UUID.randomUUID().toString().replace("-", "");

    /** 候选集与选项过滤断言共用的两个已落盘变量 */
    private static final String OBJ_SET_VAR = "objset_probe_var";
    private static final String EXTERNAL_IN_VAR = "external_in_probe_var";
    private static final String TS_VAR = "ts_probe_var";

    private PartialSettedPluginContext pluginContext;

    @Before
    public void setUp() {
        boolean ready;
        try {
            TIS tis = TIS.get();
            // DescriptorExtensionList 是惰性的：真正的扩展扫描发生在 isEmpty() 上，
            // 必须在这里物化，否则扫描异常漏到 @Before 外会变成失败而非跳过
            DescriptorExtensionList<WorkshopVariable, Descriptor<WorkshopVariable>> list =
                    tis == null ? null : tis.getDescriptorList(WorkshopVariable.class);
            ready = list != null && !list.isEmpty();
        } catch (Throwable t) {
            ready = false;
        }
        Assume.assumeTrue("当前环境未初始化 TIS（JDK17 下通常还缺 "
                + "--add-opens java.base/java.lang=ALL-UNNAMED），跳过本检查", ready);

        this.pluginContext = new PartialSettedPluginContext();
        DefaultContext context = new DefaultContext();
        // loadCurrentModuleVariables 只判 extraParam 非空，不真去加载模块；取值随意但不能为空
        UploadPluginMeta.putPluginMeta(context, UploadPluginMeta.parse(PLUGIN_META_TOKEN
                + "," + NAME_ONTOLOGY_DOMAIN + "_" + domain
                + "," + KEY_WORKSHOP + "_" + moduleName));
        pluginContext.setContext(context);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        // thread-local 不清会污染同 JVM 的其他测试（surefire 默认复用 fork）
        IPluginContext.setPluginContext(null);
        FileUtils.deleteQuietly(
                com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule.getWorkshopDir(domain, moduleName));
    }

    // ===================================================================
    //  1. 公共契约：append=false 与 extraParam.update=false
    // ===================================================================

    @Test
    public void testObjectSetSourceVariableOptionsCandidates() {
        assertCandidatePluginContract(
                WidgetOptionHelper.getObjectSetSourceVariableOptions(),
                VariableType.OBJECT_SET);
    }

    @Test
    public void testObjectSetVariableOptionsCandidates() {
        assertCandidatePluginContract(
                WidgetOptionHelper.getObjectSetVariableOptions(),
                VariableType.OBJECT_SET);
    }

    @Test
    public void testTimeSeriesSetVariableOptionsCandidates() {
        assertCandidatePluginContract(
                WidgetOptionHelper.getTimeSeriesSetVariableOptions(),
                VariableType.TIME_SERIES_SET);
    }

    /**
     * 三个供给方共用的候选插件契约：creator 可取、候选非空、候选集合与 TIS 实际扫描到的
     * 对应类型变量插件一致，且每个候选 append=false 与 extraParam.update=false 都成立。
     */
    private void assertCandidatePluginContract(
            PluginExtraProps.FieldRefConfig config, VariableType expectedType) {

        Optional<PluginExtraProps.FieldRefCreator> creatorOpt = config.getCreator();
        Assert.assertTrue("FieldRefConfig 的 creator 应可构建（WidgetOptionHelper 返回 lazy 包装，"
                + "getCreator() 触发 TIS 描述符扫描）", creatorOpt.isPresent());
        PluginExtraProps.FieldRefCreator creator = creatorOpt.get();

        List<PluginExtraProps.CandidatePlugin> candidates = creator.getCandidatePlugins();
        Assert.assertFalse("候选插件不应为空 —— " + expectedType + " 类型的变量插件至少应有一个",
                candidates.isEmpty());

        Set<String> expectedDisplayNames = expectedCandidateDisplayNames(expectedType);
        Set<String> actualDisplayNames = candidates.stream()
                .map(PluginExtraProps.CandidatePlugin::getDisplayName)
                .collect(Collectors.toCollection(TreeSet::new));
        Assert.assertEquals("候选插件集合应与 TIS 扫描到的 " + expectedType + " 变量插件一致"
                        + "（漏了新子类或混进了其它类型都算漂移）",
                expectedDisplayNames, actualDisplayNames);

        for (PluginExtraProps.CandidatePlugin candidate : candidates) {
            // 契约 1：append 必须为 false（走线格式 roundtrip 而非只调 isAppend()，
            // 见 assertRoundtrippedAppendFalse 的说明）
            assertRoundtrippedAppendFalse(candidate);

            // 契约 2：extraParam 里 DBIdentity.KEY_UPDATE 必须是 false。
            // CandidatePlugin 没有公开的 getExtraParam，走 serializeToMeta 的 KEY_EXTRA_PARAM
            // 键取回 —— 与前端实际下发的载体是同一条线格式
            JSONObject meta = candidate.serializeToMeta();
            String extraParam = meta.getString(UploadPluginMeta.KEY_EXTRA_PARAM);
            Assert.assertTrue("候选插件 '" + candidate.getDisplayName()
                            + "' 的 extraParam 不应为空（须携带 domain/workshop/update 上下文）",
                    extraParam != null && !extraParam.isEmpty());
            UploadPluginMeta parsed = UploadPluginMeta.parse(PLUGIN_META_TOKEN + "," + extraParam);
            Assert.assertEquals("候选插件 '" + candidate.getDisplayName() + "' 的 extraParam 中 "
                            + DBIdentity.KEY_UPDATE + " 应为 false",
                    String.valueOf(false), parsed.getExtraParam(DBIdentity.KEY_UPDATE));
            // 上下文键也应一并带入（domain 走 widget 配置链路的那组键 ontology_<x>）
            Assert.assertEquals("候选插件 '" + candidate.getDisplayName()
                            + "' 的 extraParam 应携带 domain 上下文",
                    domain, parsed.getExtraParam(NAME_ONTOLOGY_DOMAIN));
            Assert.assertEquals("候选插件 '" + candidate.getDisplayName()
                            + "' 的 extraParam 应携带 workshop 模块上下文",
                    moduleName, parsed.getExtraParam(KEY_WORKSHOP));
        }
    }

    /**
     * append 契约走「serializeToMeta → createFieldRefCreateor roundtrip」验证：
     * 反序列化端（{@code Props.createFieldRefCreateor}）对缺省 append 键按 TRUE 兜底，
     * 因此只有显式序列化了 {@code append:false} 才能回到 false —— 这正是四参构造
     * （append=false）与三参默认构造（append=true）在 wire format 上的唯一分界。
     * 若实现改回三参构造或删掉 append 落盘，本断言立刻红。
     */
    private static void assertRoundtrippedAppendFalse(PluginExtraProps.CandidatePlugin candidate) {
        Assert.assertFalse("候选插件 '" + candidate.getDisplayName() + "' append 必须为 false"
                        + "（「配置」hyperlink 跳转的变量创建页按覆盖模式提交）",
                candidate.isAppend());

        JSONArray serialized = PluginExtraProps.CandidatePlugin
                .serializeCandidatePlugins(List.of(candidate));
        Assert.assertEquals(1, serialized.size());
        JSONObject meta = serialized.getJSONObject(0);
        Assert.assertEquals("serializeToMeta 必须显式落 append=false"
                        + "（反序列化端对缺省键按 true 兜底）",
                false, meta.getBooleanValue(UploadPluginMeta.KEY_APPEND));

        // 与下发链路同构：creatorJ.plugin = 候选数组，经 Props.createFieldRefCreateor 还原
        JSONObject creatorJ = new JSONObject();
        creatorJ.put(PluginExtraProps.KEY_PLUGIN, serialized);
        JSONObject props = new JSONObject();
        props.put(PluginExtraProps.KEY_CREATOR, creatorJ);
        PluginExtraProps.FieldRefCreator recreated =
                PluginExtraProps.Props.createFieldRefCreateor(props);
        List<PluginExtraProps.CandidatePlugin> roundtripped = recreated.getCandidatePlugins();
        Assert.assertEquals(1, roundtripped.size());
        Assert.assertFalse("线格式 roundtrip 后 append 仍是 false（前端拿到的就是这条线格式）",
                roundtripped.get(0).isAppend());
    }

    /** TIS 实际扫描到的 expectedType 类型变量插件 displayName 集合（序参口径与实现一致） */
    private static Set<String> expectedCandidateDisplayNames(VariableType expectedType) {
        DescriptorExtensionList<WorkshopVariable, Descriptor<WorkshopVariable>> variableDesc
                = TIS.get().getDescriptorList(WorkshopVariable.class);
        Set<String> result = new TreeSet<>();
        for (Descriptor<WorkshopVariable> d : variableDesc) {
            if (d instanceof WorkshopVariable.BasicDescriptor desc
                    && desc.getVariableType() == expectedType) {
                result.add(desc.getDisplayName());
            }
        }
        return result;
    }

    // ===================================================================
    //  2. 选项侧差异：source 排除「外部写入」型
    // ===================================================================

    /**
     * 两个 OBJECT_SET 供给方的唯一差异在<b>选项</b>，不在 creator：
     * {@code getObjectSetVariableOptions()} 列出全部 OBJECT_SET 变量（含
     * {@code ExternalInputConfig} 定义的外部写入型），而
     * {@code getObjectSetSourceVariableOptions()} 必须把它排除 —— 外部写入型没有可执行的
     * 查询语义，填进「数据源」下拉会在 {@code ObjectSetVariable#resolveDataSourceBinding}
     * 抛 illegal type。
     */
    @Test
    public void objectSetSourceExcludesExternalInputVariable() throws Exception {
        seedVariable(OBJ_SET_VAR, ObjectSetVariable.class, new ObjectSetDefinitionConfig());
        seedVariable(EXTERNAL_IN_VAR, ObjectSetVariable.class, new ExternalInputConfig());
        try {
            Set<String> sourceNames = optionNames(
                    WidgetOptionHelper.getObjectSetSourceVariableOptions().getSelectOpts());
            Assert.assertEquals("「数据源」下拉只应含对象集合定义型变量，外部写入型必须被排除",
                    Set.of(OBJ_SET_VAR), sourceNames);

            Set<String> allNames = optionNames(
                    WidgetOptionHelper.getObjectSetVariableOptions().getSelectOpts());
            Assert.assertEquals("activeObjectVar / selectedObjectsVar 一侧要保留外部写入型"
                            + "（那些字段正是要写外部值）",
                    Set.of(OBJ_SET_VAR, EXTERNAL_IN_VAR), allNames);
        } finally {
            unseedVariables(OBJ_SET_VAR, EXTERNAL_IN_VAR);
        }
    }

    /**
     * TIME_SERIES_SET 供给方的选项只含时间序列集合变量，不接受其它类型 ——
     * 与 OBJECT_SET 供给方的选项过滤互为对照。
     */
    @Test
    public void timeSeriesOptionsFilterOutOtherTypes() throws Exception {
        seedVariable(TS_VAR, TimeSeriesSetVariable.class, new com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectPropertyConfig());
        seedVariable(OBJ_SET_VAR, ObjectSetVariable.class, new ObjectSetDefinitionConfig());
        try {
            Set<String> tsNames = optionNames(
                    WidgetOptionHelper.getTimeSeriesSetVariableOptions().getSelectOpts());
            Assert.assertEquals("时间序列集合变量下拉只应含 TIME_SERIES_SET 变量",
                    Set.of(TS_VAR), tsNames);

            Set<String> objNames = optionNames(
                    WidgetOptionHelper.getObjectSetVariableOptions().getSelectOpts());
            Assert.assertEquals("对象集合变量下拉只应含 OBJECT_SET 变量",
                    Set.of(OBJ_SET_VAR), objNames);
        } finally {
            unseedVariables(TS_VAR, OBJ_SET_VAR);
        }
    }

    private static Set<String> optionNames(List<? extends IdentityName> options) {
        return options.stream()
                .map(IdentityName::identityValue)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    // ===================================================================
    //  helpers —— 变量落盘 / 清理（走真实 store 链路，与 WorkshopModuleReloadTest 同款）
    // ===================================================================

    /**
     * 经 {@code WorkshopVariable.workshopVariable} 的真实持久化 store 落盘一个变量。
     * 与 {@code WorkshopModuleReloadTest#testVariableSaveInvalidatesModuleSnapshot} 同一链路
     * —— {@code loadCurrentModuleVariables} 的读侧（{@code loadAll → getPlugin}）只认这份格式。
     */
    private void seedVariable(String name, Class<? extends WorkshopVariable> clazz,
                              com.qlangtech.tis.plugin.ontology.workshop.model.definition.VariableDefinitionConfig definitionConfig)
            throws Exception {
        WorkshopVariable variable;
        try {
            variable = clazz.getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("变量子类必须有公共无参构造：" + clazz.getName(), e);
        }
        variable.name = name;
        variable.definitionConfig = definitionConfig;

        IPluginStore<WorkshopVariable> variableStore = WorkshopVariable.workshopVariable
                .getPluginStore(pluginContext, variableMeta(name));
        Assert.assertNotNull("元数据齐全时必须拿到可落盘的 store", variableStore);

        // 真实保存链路把 UploadPluginMeta 放进 Context（afterSaved 从这里取 domain/module 失效）
        DefaultContext context = new DefaultContext();
        UploadPluginMeta.putPluginMeta(context, variableMeta(name));
        Assert.assertTrue("变量 '" + name + "' 落盘应当成功", variableStore.setPlugins(pluginContext,
                Optional.of(context), Collections.singletonList(
                        new Descriptor.ParseDescribable<>(variable)), false).success);
    }

    /**
     * 删变量文件：经进程级 Memoizer 缓存的 store 读侧认文件不认缓存失效
     * （{@code loadAll} 每次都重新扫目录），删掉文件即可让后续 loadAll 看不见。
     */
    private void unseedVariables(String... names) {
        File variableDir = new File(
                com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule.getWorkshopDir(domain, moduleName),
                WorkshopVariable.VARIABLE_DIR_NAME);
        for (String name : names) {
            // 与 persistVariable 一致：name 落盘前经 normalizeName 归一（小写）
            FileUtils.deleteQuietly(new File(variableDir, name.toLowerCase() + ".xml"));
            // KeyedPluginStore 按 Key（文件绝对路径）缓存在进程级 Memoizer 里，不清的话
            // 后续 getPlugin() 还会返回已删除的实例 —— 与 WorkshopVariable.deleteStored 同款收尾
            IPluginStore<WorkshopVariable> store = WorkshopVariable.workshopVariable
                    .getPluginStore(pluginContext, variableMeta(name));
            if (store != null) {
                store.cleanPlugins();
            }
        }
    }

    /**
     * 变量专属 store 的元数据：四个 extraParam 缺一不可，
     * 与 {@code WorkshopModuleReloadTest#variableMeta} 保持同一份契约。
     */
    private UploadPluginMeta variableMeta(String variableName) {
        UploadPluginMeta pluginMeta = UploadPluginMeta.create(Ontology.ONTOLOGY);
        pluginMeta.putExtraParams(NAME_ONTOLOGY_DOMAIN, domain);
        pluginMeta.putExtraParams(KEY_WORKSHOP, moduleName);
        pluginMeta.putExtraParams(OntologyValueType.KEY_START_PERSISTENCE, Boolean.TRUE.toString());
        pluginMeta.putExtraParams(IdentityName.PLUGIN_IDENTITY_NAME, variableName);
        return pluginMeta;
    }

}
