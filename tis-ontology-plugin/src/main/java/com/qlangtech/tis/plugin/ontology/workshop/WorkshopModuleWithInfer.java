package com.qlangtech.tis.plugin.ontology.workshop;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.datax.IManipulateStatus;
import com.qlangtech.tis.datax.job.SSEEventWriter;
import com.qlangtech.tis.datax.job.SSERunnable;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.IStoreSelfManagement;
import com.qlangtech.tis.extension.MultiStepsSupportHost;
import com.qlangtech.tis.extension.MultiStepsSupportHostDescriptor;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.lang.PayloadLink;
import com.qlangtech.tis.manage.common.IAjaxResult;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityDesc;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.manipulate.ManipulatePluginCacheRegister;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.OntologyDomainManipulate;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.ai.ComponentFactory;
import com.qlangtech.tis.plugin.ontology.workshop.ai.DraftDependencyValidator;
import com.qlangtech.tis.plugin.ontology.workshop.ai.GenerateRequest;
import com.qlangtech.tis.plugin.ontology.workshop.ai.GenerationException;
import com.qlangtech.tis.plugin.ontology.workshop.ai.WorkshopAIGenerator;
import com.qlangtech.tis.plugin.ontology.workshop.ai.WorkshopDraftRegistry;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.DraftArtifact;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationResult;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopAIGeneratePreviewStep;
import com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopModuleConfigStep;
import com.qlangtech.tis.plugin.ontology.workshop.enums.SectionParentType;
import com.qlangtech.tis.plugin.ontology.workshop.exception.WorkshopFormParserException;
import com.qlangtech.tis.plugin.ontology.workshop.model.AbstractWorkshopSection;
import com.qlangtech.tis.plugin.ontology.workshop.model.AutoRefreshConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.AutoRefreshConfigOff;
import com.qlangtech.tis.plugin.ontology.workshop.model.ConditionalVisibilityOff;
import com.qlangtech.tis.plugin.ontology.workshop.model.ModuleAutoRefreshConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.ModuleRoutingConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.RoutingConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.RoutingConfigOff;
import com.qlangtech.tis.plugin.ontology.workshop.model.SectionChild;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopCptParentId;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopFormParser;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopHeader;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopOverlay;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopSection;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.page.PageTemplate;
import com.qlangtech.tis.plugin.ontology.workshop.service.VariableComputationService;
import com.qlangtech.tis.plugin.ontology.workshop.service.WorkshopModuleService;
import com.qlangtech.tis.plugin.ontology.workshop.store.AbstractWorkshopEntityStore;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopOverlayStore;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopPageStore;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopSectionStore;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetDisplayStore;
import com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore;
import com.qlangtech.tis.plugin.ontology.workshop.widget.AbstractWidgetDisplayConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.CompactDisplayConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WidgetDisplayConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.trigger.util.JsonUtil;
import com.qlangtech.tis.util.AttrValMap;
import com.qlangtech.tis.util.DefaultDescriptorsJSON;
import com.qlangtech.tis.util.DescribableJSON;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.RobustReflectionConverter2;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.lang.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.getOntologyDomainDir;

/**
 * Workshop Module AI 向导形态（搁置中）。
 * <p>
 * AI 三步创建向导（Step1 配置 → Step2 AI 提示词 → Step3 预览勾选）+ {@code workshop_ai_generate}
 * 端点 + 草稿消费落盘，全部继承自 {@link WorkshopModule}（非 AI 基础设施），本类只增量放
 * MultiStepsSupportHost 接线与 AI 部分。
 * <p>
 * <b>搁置说明</b>：{@link #DefaultDescriptor} 已摘掉 {@code @TISExtension} 注解 —— 前端
 * 「技能」菜单不再出现 AI 向导入口，但代码/端点全部保留可编译；重新启用 = 把注解加回
 * （届时 Desc displayName 需与普通版区分）。
 *
 * @see WorkshopPage
 * @see WorkshopSection
 * @see WorkshopWidget
 * @see WorkshopOverlay
 * @see WorkshopVariable
 * @see WorkshopHeader
 */
@SuppressWarnings("all")
public class WorkshopModuleWithInfer extends WorkshopModule implements MultiStepsSupportHost {

    private static final Logger logger = LoggerFactory.getLogger(WorkshopModule.class);

    /**
     * 每个 (domain, module) 的数据版本号。写成功后由 {@link #invalidateWorkshopData} 递增。
     * <p>
     * 只存计数器、不持有模块实例 —— 失效动作绝不能反过来触发 domain 缓存加载。
     */
    private static final ConcurrentMap<String, Long> WORKSHOP_DATA_GENERATION = new ConcurrentHashMap<>();

    // ==================================================================
    //  step-22：多步骤宿主（创建向导 = Step1 模块配置 → Step2 AI 提示词 → Step3 预览）
    // ==================================================================

    /**
     * 向导步骤实例（最终提交经 {@code Descriptor.visitMultiStepsHost} →
     * {@code setSteps} 组装；存量 XML 无此字段 —— XStream 读侧容忍缺失）。
     */
    private OneStepOfMultiSteps[] _stepsPlugin;

    @Override
    public void setSteps(OneStepOfMultiSteps[] stepsPlugin) {
        this._stepsPlugin = Objects.requireNonNull(stepsPlugin, "stepsPlugin can not be null");
        // visitMultiStepsHost 只组装步骤、不解析宿主自身 @FormField
        // （MultiStepsHostPluginFormProperties.containProperty=false）—— 宿主字段从这里
        // 回拷：落盘 XML 形态与存量直读方（module.name 等字段访问）语义都保持不变
        if (stepsPlugin.length > 0 && stepsPlugin[0] instanceof WorkshopModuleConfigStep step1) {
            this.name = step1.name;
            this.description = step1.description;
            this.stateSavingEnabled = step1.stateSavingEnabled;
            this.autoRefreshConfig = step1.autoRefreshConfig;
            this.routingConfig = step1.routingConfig;
        }
    }

    /**
     * {@code MultiStepsHostPluginFormProperties.getInstancePropsJson} 对空步骤直接抛
     * {@code IllegalStateException} —— 存量实例（XML 里无步骤数据）打开编辑框时由本
     * getter 现场<b>合成</b> Step1 视图兜底（读侧适配，不落盘、不写回）。合成步骤的
     * {@code processPreSaved} 为空实现，回填渲染安全。
     *
     * <p>⚠️ 前端快照 GET 序列化宿主时本方法返回值会进 JSON —— 用
     * {@code @JSONField(serialize=false)} 屏蔽（活实例/合成视图都不能进 GET 线格式）。
     */
    @Override
    @JSONField(serialize = false)
    public OneStepOfMultiSteps[] getMultiStepsSavedItems() {
        if (this._stepsPlugin != null) {
            return this._stepsPlugin;
        }
        // 存量兼容：从宿主存量字段合成 Step1（仅视图）
        WorkshopModuleConfigStep step1 = new WorkshopModuleConfigStep();
        step1.name = this.name;
        step1.description = this.description;
        step1.stateSavingEnabled = this.stateSavingEnabled;
        step1.autoRefreshConfig = this.autoRefreshConfig;
        step1.routingConfig = this.routingConfig;
        return new OneStepOfMultiSteps[]{step1};
    }

    // 标识属性
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require, Validator.identity})
    public String name;

    private String ontologyDomain;
    @FormField(ordinal = 1, type = FormFieldType.TEXTAREA)
    public String description;

//    @FormField(ordinal = 2, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
//    public String ontologyDomainId;

    // 模块级配置
    @FormField(ordinal = 3, type = FormFieldType.ENUM)
    public Boolean stateSavingEnabled = false;

    /**
     * 自动刷新配置（多态插件）：{@link AutoRefreshConfig} 启用 / {@link AutoRefreshConfigOff} 不启用，
     * 开关由 impl 类型承担，不再有 enabled 布尔字段。
     *
     * <p>对标 Palantir Foundry Workshop 的 <b>Auto-refresh</b> 应用配置
     * （镜像文档 {@code foundry/workshop/detail/05-app-config/auto-refresh.md}）：
     * 让模块内数据随本体数据变化自动更新，全程无需用户手动刷新。开启后，模块内
     * 被注册关注的 object set 会监听来自 Foundry 任意角落的更新 —— 其他用户执行
     * Action 造成的本体数据写入、上游数据集成造成的编辑、流式数据源新增的记录 ——
     * 一旦发生，当前模块的全部数据自动刷新。
     *
     * <p>适用的典型场景是对<b>数据新鲜度</b>敏感的应用：实时看板、多人协同的
     * 运营工作流等。
     *
     * <p>两个配置项的语义（均对标 Palantir Settings 面板）：
     * <ul>
     *   <li>{@link AutoRefreshConfig#intervalSeconds} —— 「Minimum seconds between
     *       refresh」：两次刷新之间的<b>最小</b>时间间隔，保证模块不会被高频刷新拖垮；
     *       它不影响首次刷新延迟。Palantir 当前最频繁档位是 10 秒，本工程未强制下限，
     *       但配置过小的值同样要考虑服务稳定性。</li>
     *   <li>{@link AutoRefreshConfig#allowUserControl} —— 「Control auto-refresh
     *       updates with events」：是否允许终端用户在会话内暂停/恢复自动刷新的生效。
     *       Palantir 的实现入口是模块事件（Enable/Disable auto-refresh updates），
     *       典型载体是 Button Group widget 的按钮。</li>
     * </ul>
     *
     * <p>使用注意（对标文档 Limitations）：
     * <ul>
     *   <li>被关注的 object set 必须出现在<b>可见的 widget</b> 里才会触发刷新 ——
     *       藏在收起抽屉里的 object set 只在抽屉打开时刷新；浏览器标签页最小化或
     *       非当前激活标签时同样暂停，回到前台立即补一次刷新。</li>
     *   <li>自动刷新会放大数据加载量与相关成本；数据实时性要求不高的应用
     *       （对本字段选 {@link AutoRefreshConfigOff}）是文档明示的合理选择。</li>
     *   <li>含用户输入的工作流要当心刷新导致变量/widget 状态被重置；
     *       搭配 Data Freshness widget 可在 UI 上直接展示数据最近更新时间。</li>
     * </ul>
     */
    @FormField(ordinal = 4)
    public ModuleAutoRefreshConfig autoRefreshConfig;

    /**
     * 路由配置（多态插件）：{@link RoutingConfig} 启用 / {@link RoutingConfigOff} 不启用，
     * 开关由 impl 类型承担，不再有 enabled 布尔字段。
     *
     * <p>对标 Palantir Foundry Workshop 的 <b>Routing</b> 应用配置
     * （镜像文档 {@code foundry/workshop/detail/05-app-config/routing.md}）：
     * 把模块的特定状态/视图写入 URL，让用户通过<b>链接分享</b>把当前看到的视图
     * 原样带给别人 —— 对方打开链接，模块恢复到分享时刻的状态。
     *
     * <p>Palantir 侧路由向 URL 写两类状态：
     * <ul>
     *   <li><b>页面状态</b>：开启路由后，当前页面的页面 ID 写入 URL。没有定义
     *       页面 ID 的页面不写入，这类页面在加载时回落到模块默认页。
     *       TIS 侧对应「页面按 {@code WorkshopPage#id}（UUID）寻址、routeId 只做
     *       URL 寻址、默认页恒 pages[0]」的既有约定。</li>
     *   <li><b>变量状态</b>：配置了「随 URL 更新」行为的模块接口变量，其当前值
     *       直接写成 URL 查询参数；加载时若查询参数键命中某个变量的外部 ID，
     *       则<b>无论该变量的 URL 包含行为如何配置</b>，参数值都作为该变量的初值 ——
     *       这正是链接分享能还原状态的机制。变量级的 URL 包含行为（仅可见时写入 /
     *       恒写入 / 永不写入）属于<b>变量侧</b>配置，TIS 侧由
     *       {@code WorkshopVariable#routingConfig}（VariableRoutingConfig 家族）承担，
     *       不在本字段上。</li>
     * </ul>
     *
     * <p>两点差异说明：
     * <ul>
     *   <li>{@link RoutingConfig#urlPattern} 是本工程的扩展配置（自定义 URL 路由
     *       规则模板），Palantir 原生路由没有它 —— 原生写的是标准模块 URL +
     *       页面段 + 变量查询参数，没有「模式」概念。</li>
     *   <li>嵌入模块不继承父模块的路由配置：要用被嵌模块的变量值参与路由，
     *       需把变量加进子模块的 module interface 并在嵌入配置里显式传入。</li>
     * </ul>
     */
    @FormField(ordinal = 5)
    public ModuleRoutingConfig routingConfig;
    // 聚合子实体（使用强类型 List）
    //
    // 这三个集合与 header 都是 transient、且 @FormField 被注释掉：子实体不走模块表单，
    // 而是各自独立落盘（pages → WorkshopPageStore、variables → WorkshopVariableStore、
    // header → WorkshopHeaderStore），读取时由 load()/loadAll() 回填。
    // WorkshopModule.json 里因此也没有这几个 key —— 它们不在表单上出现。
    // @FormField(ordinal = 10, type = FormFieldType.MULTI_SELECTABLE)
    public transient List<WorkshopPage> pages = new ArrayList<>();

    // @FormField(ordinal = 11, type = FormFieldType.MULTI_SELECTABLE)
    public transient List<WorkshopOverlay> overlays = new ArrayList<>();

    // @FormField(ordinal = 12, type = FormFieldType.MULTI_SELECTABLE)
    public transient List<WorkshopVariable> variables = new ArrayList<>();

    /**
     * 页头里的 widget（页头导航条 / 页头文字 / 页头按钮等）。
     *
     * <p>与 {@link #pages} 同为 {@code transient}：widget 实体本身落盘在
     * {@code widgets/{id}.xml}，页头归属由 {@code sectionId = WorkshopWidget.HEADER_SECTION_ID}
     * 这个哨兵表达，加载时由 {@code loadLayout} 过滤出来整体赋给本字段。
     *
     * <p><b>绝不放进 {@code header.vals}</b>：{@code header-update} 的 {@code toPostBody}
     * 会把数组误包成 {@code {_primaryVal: [...]}}，还会连带把标题 / 背景色写坏
     * （见 {@code models/module.model.ts} 的同名注释）。
     */
    public transient List<WorkshopWidget> headerWidgets = new ArrayList<>();

    /**
     * 模块级页头配置（标题 / 方向 / 折叠等）。
     * <p>
     * 与 module 是 1:1，由 {@link com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopHeaderStore}
     * 独立落盘（{@code ontology/{domain}/workshop/{moduleName}/header/{moduleName}.xml}），
     * 不随模块 XML 走，理由见该类的类注释。
     * 前端配置入口在 Workshop 编辑器的 Layout 面板（对标 Palantir 的 Header 面板）。
     */
    public transient WorkshopHeader header;

    // 子实体回填状态（不落盘）。XStream 通过 readResolve() 触发一次回填；
    // 写侧递增 generation 后，下一次 load()/loadAll() 会重建。
    private transient boolean workshopDataLoaded;
    private transient long workshopDataGeneration = Long.MIN_VALUE;
    private transient String workshopDataKey;

    // 非表单字段（不需要 @FormField）
    private String id;
    private String createdBy;
    private LocalDateTime createdAt;
    private String updatedBy;
    private LocalDateTime updatedAt;

    public static File getWorkshopDir(String ontologyName, String workshop) {
        if (StringUtils.isEmpty(ontologyName)) {
            throw new IllegalArgumentException("param ontologyName can not be empty");
        }
        if (StringUtils.isEmpty(workshop)) {
            throw new IllegalArgumentException("param workshop can not be empty");
        }
        return new File(getOntologyDomainDir(ontologyName), OntologyDomain.KEY_WORKSHOP + File.separator + workshop);
    }

    /**
     * 本模块的全部页面，按 {@code sortOrder} 升序。数据由 {@link #loadPages} 在
     * {@link #load} / {@link #loadAll} 时从独立存储回填。
     */
    public List<WorkshopPage> loadAllPage() {
        List<WorkshopPage> result = pages == null ? new ArrayList<>() : new ArrayList<>(pages);
        result.sort((a, b) -> {
            int ao = a.sortOrder != null ? a.sortOrder : 0;
            int bo = b.sortOrder != null ? b.sortOrder : 0;
            return Integer.compare(ao, bo);
        });
        return result;
    }


    public static WorkshopModule load(String ontologyDomain, String modeuleName) {
        ManipulatePluginCacheRegister.TemplateManipulateStore<OntologyDomainManipulate> manipulateStore
                = getManipulateStore(ontologyDomain, false);
        WorkshopModule module = manipulateStore.getManipuldate(IdentityName.create(modeuleName), WorkshopModule.class);
        if (module != null) {
            module.ensureWorkshopData(ontologyDomain, modeuleName);
        }
        return module;
    }

    public static List<WorkshopModule> loadAll(String ontologyDomain) {
        ManipulatePluginCacheRegister.TemplateManipulateStore<OntologyDomainManipulate> manipulateStore
                = getManipulateStore(ontologyDomain, false);
        List<WorkshopModule> modules = manipulateStore.getManipuldaties(WorkshopModule.class);
        for (WorkshopModule module : modules) {
            if (module != null) {
                module.ensureWorkshopData(ontologyDomain, module.name);
            }
        }
        return modules;
        //  return manipulateStore.getManipuldate(IdentityName.create(modeuleName), WorkshopModule.class);
    }

    private static String workshopDataKey(String ontologyDomain, String moduleName) {
        return ontologyDomain + ' ' + moduleName;
    }

    /**
     * 页面/分区/浮层/Widget 写成功后调用，递增该模块的数据版本号。
     * <p>
     * 只改计数器，不做任何缓存查找或加载 —— 可以从任意写路径安全调用。
     */
    public static void invalidateWorkshopData(String ontologyDomain, String moduleName) {
        if (StringUtils.isEmpty(ontologyDomain) || StringUtils.isEmpty(moduleName)) {
            return;
        }
        WORKSHOP_DATA_GENERATION.merge(workshopDataKey(ontologyDomain, moduleName), 1L, Long::sum);
    }

    /**
     * 回填子实体：每个模块实例只做一次；写入后 generation 变化则重建。
     * <p>
     * 用 {@code synchronized} 串行化同一实例的重建 —— XStream 反序列化与业务读取
     * 可能并发进入，{@link #loadLayout} 的整体赋值也依赖这一点。
     */
    synchronized void ensureWorkshopData(String ontologyDomain, String moduleName) {
        if (StringUtils.isEmpty(ontologyDomain) || StringUtils.isEmpty(moduleName)) {
            return;
        }
        final String key = workshopDataKey(ontologyDomain, moduleName);
        // 必须在加载前捕获版本号：加载期间若有并发写递增，宁可下次多读一次，
        // 也不能把旧数据标记成最新
        final long observedGeneration = WORKSHOP_DATA_GENERATION.getOrDefault(key, 0L);
        if (workshopDataLoaded && key.equals(workshopDataKey)
                && workshopDataGeneration == observedGeneration) {
            return;
        }
        loadVariables(ontologyDomain, moduleName, this);
        loadHeader(ontologyDomain, moduleName, this);
        loadPages(ontologyDomain, moduleName, this);
        loadLayout(ontologyDomain, moduleName, this);
        this.workshopDataKey = key;
        this.workshopDataGeneration = observedGeneration;
        this.workshopDataLoaded = true;
    }

    /**
     * XStream 反序列化完成后的回调（机制见 {@code PluginStore#load()} 中 unmarshal 处注释）。
     * <p>
     * 子实体（pages/sections/variables/header）是 transient，模块 XML 里没有；
     * 在这里一次性回填，避免每次业务读取都重新扫盘并重复挂载。
     */
    private Object readResolve() {
        // 插件元数据扫描 / dry-run 场景不做 I/O
        if (!RobustReflectionConverter2.usedPluginInfo.get().isCacheable()) {
            return this;
        }
        final String domain = StringUtils.trimToNull(this.ontologyDomain);
        final String module = StringUtils.trimToNull(this.name);
        // 老 XML 没有 ontologyDomain 或运行时尚未初始化：跳过，
        // 由 WorkshopModule.load(domain, name) 携带权威参数兜底
        if (domain == null || module == null || TIS.get() == null) {
            return this;
        }
        try {
            ensureWorkshopData(domain, module);
        } catch (RuntimeException | LinkageError e) {
            // 单个损坏的子文件不能拖垮整个 domain store 的加载；
            // load() 仍是权威路径，会在请求线程里重试并暴露真实错误
            logger.warn("preload workshop data failed, domain:{}, module:{}; will retry on load()",
                    domain, module, e);
        }
        return this;
    }

    /**
     * 从独立存储回填 {@link #pages}。
     * <p>
     * pages 是 transient 字段（模块 XML 里没有），不回填的话 doGet 下发不了页面列表，
     * {@code WidgetOptionHelper#getWorkshopPageOptions} 的页面下拉也恒为空。
     * <p>
     * 每个模块实例只回填一次（反序列化时由 {@link #readResolve()} 触发）；
     * 页面写成功后 {@link #invalidateWorkshopData} 递增版本号，下一次读取会重建。
     */
    private static void loadPages(String ontologyDomain, String moduleName, WorkshopModule module) {
        if (module == null || StringUtils.isEmpty(ontologyDomain) || StringUtils.isEmpty(moduleName)) {
            return;
        }
        module.pages = WorkshopPage.loadAll(ontologyDomain, moduleName);
    }

    /**
     * 从独立存储回填 {@link #overlays}，并把 section / widget 挂回各自的父容器，重建编辑器需要的整棵树。
     *
     * <p>三类实体各自独立落盘（{@link WorkshopOverlayStore} / {@link WorkshopSectionStore} /
     * {@link WorkshopWidgetStore}），归属关系由子侧外键表达：
     * <ul>
     *   <li>section → {@link AbstractWorkshopSection#parent}（PAGE / OVERLAY）</li>
     *   <li>widget → {@link WorkshopWidget#sectionId}</li>
     * </ul>
     * 必须在 {@link #loadPages} 之后调用 —— 挂 section 需要页面对象已经就位。
     *
     * <p>子分区（{@link SectionChild}）不是独立实体，它们嵌在父 section 的 {@code childSections} 里
     * 随同一个 XML 落盘，因此不参与挂载，只登记到「id → section」的索引里，供 widget 挂载时查找。
     *
     * <p><b>重建语义</b>：page/section/widget 实例被 {@code PluginStore} 缓存复用，不能在它们上面
     * {@code add} / {@code clear} —— 那样每次读取都会重复追加（历史 OOM 的根因）。这里先在本地
     * 构建完整列表并归一化，最后整体替换引用；并发重建最多是两份完整快照的竞争，长度始终受
     * 落盘实体数约束。
     */
    private static void loadLayout(String ontologyDomain, String moduleName, WorkshopModule module) {
        if (module == null || StringUtils.isEmpty(ontologyDomain) || StringUtils.isEmpty(moduleName)) {
            return;
        }

        Map<String, WorkshopPage> pages = new LinkedHashMap<>();
        if (module.pages != null) {
            for (WorkshopPage page : module.pages) {
                pages.put(page.identityValue(), page);
            }
        }

        module.overlays = new ArrayList<>(WorkshopOverlayStore.create(ontologyDomain, moduleName).listAll());
        Map<String, WorkshopOverlay> overlays = new LinkedHashMap<>();
        for (WorkshopOverlay overlay : module.overlays) {
            overlays.put(overlay.identityValue(), overlay);
        }

        // 父容器 → 子 section 的本地桶。预置所有页面/浮层：没有子项的父容器也会拿到空 list，
        // 从而清掉上一次挂载残留的引用。
        Map<String, List<WorkshopSection>> sectionsByPageId = new LinkedHashMap<>();
        for (String pageId : pages.keySet()) {
            sectionsByPageId.put(pageId, new ArrayList<>());
        }
        Map<String, List<WorkshopSection>> sectionsByOverlayId = new LinkedHashMap<>();
        for (String overlayId : overlays.keySet()) {
            sectionsByOverlayId.put(overlayId, new ArrayList<>());
        }

        List<WorkshopSection> sections = WorkshopSectionStore.create(ontologyDomain, moduleName).listAll();
        Map<String, AbstractWorkshopSection> sectionsById = new LinkedHashMap<>();
        for (WorkshopSection section : sections) {
            WorkshopCptParentId parent = section.parent;
            if (parent == null) {
                // 归属字段缺失的半残数据：挂不到任何父容器上（文件仍在，下一次快照保存按差集处理）
                continue;
            }
            switch (parent.parentType) {
                case PAGE -> {
                    List<WorkshopSection> bucket = sectionsByPageId.get(parent.parentId);
                    if (bucket != null) {
                        bucket.add(section);
                    }
                }
                case OVERLAY -> {
                    List<WorkshopSection> bucket = sectionsByOverlayId.get(parent.parentId);
                    if (bucket != null) {
                        bucket.add(section);
                    }
                }
                case SECTION -> {
                    // 子分区随父 section 落盘，独立文件中的记录不应出现在顶层树里
                    continue;
                }
            }
            sectionsById.put(section.identityValue(), section);
            if (section.childSections != null) {
                for (SectionChild child : section.childSections) {
                    sectionsById.put(child.identityValue(), child);
                }
            }
        }

        // widget 同样先按 sectionId 归到本地桶，再整体赋给 section.widgets。
        // 页头 widget 的 sectionId 是哨兵（不属于任何 section），单独收进 headerWidgets ——
        // 不能落进下面「未知 section 丢弃」那个分支，否则刷新后页头 widget 全部消失。
        Map<String, List<WorkshopWidget>> widgetsBySectionId = new LinkedHashMap<>();
        List<WorkshopWidget> headerWidgets = new ArrayList<>();
        for (WorkshopWidget widget : WorkshopWidgetStore.create(ontologyDomain, moduleName).listAll()) {
            if (WorkshopWidget.HEADER_SECTION_ID.equals(widget.sectionId)) {
                headerWidgets.add(widget);
                continue;
            }
            if (widget.sectionId == null || !sectionsById.containsKey(widget.sectionId)) {
                continue;
            }
            widgetsBySectionId.computeIfAbsent(widget.sectionId, k -> new ArrayList<>()).add(widget);
        }
        headerWidgets.sort(Comparator.comparingInt(w -> w.sortOrder == null ? 0 : w.sortOrder));

        // 显示配置是独立实体（widgets/{id}_display.xml）：一次性扫目录建索引再按 widgetId 挂回去，
        // 避免逐 widget 一次文件存在性检查 + 解析。没配置过的 widget 对应 null。
        // 索引键是显示配置实例上的 widgetId（identity），与 widget 侧的 identityValue 同一口径。
        Map<String, AbstractWidgetDisplayConfig> displaysByWidgetId =
                WorkshopWidgetDisplayStore.create(ontologyDomain, moduleName).listAllByWidgetId();
        // 页头 widget 与 section 内 widget 走同一套显示配置回填
        List<WorkshopWidget> allWidgets = new ArrayList<>(headerWidgets);
        widgetsBySectionId.values().forEach(allWidgets::addAll);
        for (WorkshopWidget widget : allWidgets) {
            AbstractWidgetDisplayConfig loaded = displaysByWidgetId.get(widget.identityValue());
            // configClazzOf 要查一次 descriptor，没配过 Display 的 widget 不必查
            if (loaded != null) {
                widget.display = reconcileDisplay(
                        AbstractWidgetDisplayConfig.configClazzOf(widget), loaded);
            }
        }

        // 子侧外键 + 序号归一化（只改标量字段，不动集合）
        for (Map.Entry<String, List<WorkshopSection>> entry : sectionsByPageId.entrySet()) {
            normalizeSections(entry.getValue(), WorkshopCptParentId.pageParent(entry.getKey()));
        }
        for (Map.Entry<String, List<WorkshopSection>> entry : sectionsByOverlayId.entrySet()) {
            normalizeSections(entry.getValue(), WorkshopCptParentId.overlayParent(entry.getKey()));
        }

        // 所有 section（含子分区、含孤儿）都整体替换 widgets —— 长度永远不超过落盘实体数
        for (WorkshopSection section : sections) {
            section.widgets = takeWidgets(widgetsBySectionId, section.identityValue());
            section.normalizeChildSectionOrder();
            normalizeConditionalVisibility(section);
            normalizeWidgetConditionalVisibility(section.widgets);
            if (section.childSections != null) {
                for (SectionChild child : section.childSections) {
                    child.widgets = takeWidgets(widgetsBySectionId, child.identityValue());
                    normalizeConditionalVisibility(child);
                    normalizeWidgetConditionalVisibility(child.widgets);
                }
            }
        }

        // 整体赋值（不 clear、不 append）：并发重建只会留下某一份完整快照
        for (WorkshopPage page : pages.values()) {
            page.sections = sectionsByPageId.getOrDefault(page.identityValue(), new ArrayList<>());
            page.normalizeSectionOrder();
        }
        for (WorkshopOverlay overlay : overlays.values()) {
            overlay.sections = sectionsByOverlayId.getOrDefault(overlay.identityValue(), new ArrayList<>());
            overlay.normalizeSectionOrder();
        }

        normalizeWidgetConditionalVisibility(headerWidgets);
        // 同样整体赋值：headerWidgets 与 pages/overlays 一样是加载期回填的内存视图
        module.headerWidgets = headerWidgets;
    }

    private static void normalizeSections(List<WorkshopSection> sections, WorkshopCptParentId parent) {
        for (WorkshopSection section : sections) {
            section.parent = parent;
        }
        AbstractWorkshopSection.normalizeOrder(sections,
                s -> s.sortOrder == null ? 0 : s.sortOrder,
                (s, index) -> s.sortOrder = index);
    }

    /**
     * 条件可见性缺失时补 off —— XStream 反序列化不走字段初始化，旧 XML 里没有该元素时为
     * {@code null}；服务端对象补成 off 后满足「默认不启用」的不变量（前端同样把 null 视为 off）。
     */
    private static void normalizeConditionalVisibility(AbstractWorkshopSection section) {
        if (section.conditionalVisibility == null) {
            section.conditionalVisibility = new ConditionalVisibilityOff();
        }
    }

    /**
     * widget 的条件可见性同样缺失补 off（理由见
     * {@link #normalizeConditionalVisibility(AbstractWorkshopSection)}）。
     */
    private static void normalizeWidgetConditionalVisibility(List<WorkshopWidget> widgets) {
        if (widgets == null) {
            return;
        }
        for (WorkshopWidget widget : widgets) {
            if (widget.conditionalVisibility == null) {
                widget.conditionalVisibility = new ConditionalVisibilityOff();
            }
        }
    }

    /**
     * 把落盘的显示配置归一到目标 impl（{@code targetClazz}，由
     * {@link AbstractWidgetDisplayConfig#configClazzOf} 按 Widget 类型算出）。
     *
     * <p>正常情况类名一致，原样返回。不一致只可能来自存量数据：显示配置独立落盘之前，
     * 「完整 / 精简」由 Widget 继承的两条分支决定，有人手工搬过文件、或 widget 换过类型。
     * 此时<b>保留两个 impl 共有的 {@code width}</b>，其余取目标类的字段默认值 ——
     * height / displayOptimization 对新类型没有语义，带着错误语义比丢掉更糟。
     *
     * <p>只在内存里归一：文件本身要等下一次保存 Display 才被改写成新的类名。
     */
    static AbstractWidgetDisplayConfig reconcileDisplay(
            Class<? extends AbstractWidgetDisplayConfig> targetClazz, AbstractWidgetDisplayConfig loaded) {
        if (loaded == null) {
            return null;
        }
        if (loaded.getClass() == targetClazz) {
            return loaded;
        }
        AbstractWidgetDisplayConfig target;
        try {
            target = targetClazz.getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("can not instantiate " + targetClazz.getName(), e);
        }
        // 身份必须跟着搬：归一后的实例要能继续回答「我属于哪个 widget」，
        // 否则下一次保存 / 差集删除报告的 id 就是 null
        target.widgetId = loaded.widgetId;
        if (target instanceof CompactDisplayConfig compact && loaded instanceof WidgetDisplayConfig full) {
            compact.width = full.width;
        } else if (target instanceof WidgetDisplayConfig full && loaded instanceof CompactDisplayConfig compact) {
            full.width = compact.width;
        }
        return target;
    }

    private static List<WorkshopWidget> takeWidgets(
            Map<String, List<WorkshopWidget>> widgetsBySectionId, String sectionId) {
        List<WorkshopWidget> widgets = new ArrayList<>(
                widgetsBySectionId.getOrDefault(sectionId, Collections.emptyList()));
        AbstractWorkshopSection.normalizeOrder(widgets,
                w -> w.sortOrder == null ? 0 : w.sortOrder,
                (w, index) -> w.sortOrder = index);
        return widgets;
    }

    /**
     * 从独立存储回填 {@link #variables}。
     * <p>
     * variables 是 transient 字段，模块 XML 里没有它（XStream 会跳过 transient），
     * 因此必须在这里补上，否则 {@link #findVariableByName(String)} 恒为 null，
     * WidgetOptionHelper 的变量下拉也拿不到数据。
     */
    private static void loadVariables(String ontologyDomain, String moduleName, WorkshopModule module) {
        if (module == null || StringUtils.isEmpty(ontologyDomain) || StringUtils.isEmpty(moduleName)) {
            return;
        }
        //  module.variables = WorkshopVariableStore.create(ontologyDomain, moduleName).listAll();

        module.variables = WorkshopVariable.loadAll(ontologyDomain, moduleName);
    }

    /**
     * 从独立存储回填 {@link #header}。
     * <p>
     * header 与 variables 同理是 transient 字段，模块 XML 里没有它，不回填的话
     * doGet 下发的 JSON 里就没有 header，前端 {@code module-container.component.html}
     * 的 {@code *ngIf="module.header?.vals?.visible"} 恒为 false —— 整个
     * {@code <app-workshop-header>} 不渲染。
     * <p>
     * 尚未配置过时回落到默认 header（{@code visible = true}）而不是 null：
     * 前端要靠它渲染出顶部工具栏，编辑器也要靠它才有可编辑的对象。
     */
    private static void loadHeader(String ontologyDomain, String moduleName, WorkshopModule module) {
        if (module == null || StringUtils.isEmpty(moduleName)) {
            return;
        }
        module.header = WorkshopHeader.loadOrDefault(ontologyDomain, moduleName);
    }

    @Override
    public void beforeSaved(IPluginContext pluginContext, Optional<Context> context) {
        OntologyPluginMeta pluginMeta = OntologyPluginMeta.createPluginMeta();
        this.ontologyDomain = Objects.requireNonNull(pluginMeta, "pluginMeta can not be null").getDomain();
        if (StringUtils.isEmpty(this.id)) {
            this.id = UUID.randomUUID().toString();
        }
        if (this.createdAt == null) {
            this.createdAt = LocalDateTime.now();
        }
        this.updatedAt = LocalDateTime.now();
    }

    @Override
    public void afterSaved(IPluginContext pluginContext, Optional<Context> context) {

    }

    /**
     * step-22：最终提交的草稿落盘（用户在 Step3 预览页确认后才走到这里）。
     *
     * <p>时序（BasicManipuldateProcessor.manipuldateProcess final 链）：先
     * {@code replaceInStore}（宿主 XML 落盘，内部链路触发 {@link #beforeSaved} 补
     * domain/id/时间戳）→ 再本钩子 —— 草稿落盘失败时宿主 XML 已在，模块存在但内容
     * 为空，比「草稿产物孤儿化」更可清理。
     *
     * <p>存量实例 meta 编辑 / 非 AI 创建流（注册器不存在）→ 只更新模块配置，直接返回。
     *
     * <p>勾选否决：skipIds 过滤批产物 → 按<b>选中</b> widget 重建默认页（原页含被否决
     * widget，且 sectionId/sortOrder 依赖 widget 清单，重建比过滤干净）→ 原签名
     * {@code ComponentFactory.persist}（page replaceAll + section 差集删除语义自动保持）。
     */
    @Override
    protected void afterManipuldateProcess(IPluginContext pluginContext, Optional<Context> context,
                                           com.qlangtech.tis.plugin.ds.manipulate.ManipulateItemsProcessor itemsProcessor) {
        // 1. 宿主是常驻 manipulate 插件：内存缓存注册器维护必须保留
        super.afterManipuldateProcess(pluginContext, context, itemsProcessor);

        if (this._stepsPlugin == null || this._stepsPlugin.length <= 0) {
            return; // 存量实例（合成步骤）—— meta 编辑
        }
        WorkshopModuleConfigStep step1 //
                = (WorkshopModuleConfigStep) this._stepsPlugin[OneStepOfMultiSteps.Step.Step1.getStepIndex()];
        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(itemsProcessor.getPluginMeta());
        WorkshopDraftRegistry registry = WorkshopDraftRegistry.get(meta.getDomain(), step1.name, false);
        if (registry == null) {
            // 非 AI 创建流（如手工创建只填配置直接提交）—— 无草稿可落
            logger.info("workshop module [{}] saved without draft registry (manual path)", step1.name);
            return;
        }
        DraftArtifact artifact = registry.getArtifact();
        if (artifact == null) {
            throw new IllegalStateException("模块 [" + step1.name + "] 的草稿尚未生成完成，"
                    + "请回「AI 生成」步骤重新执行后再提交");
        }
        WorkshopAIGeneratePreviewStep step3 //
                = (WorkshopAIGeneratePreviewStep) this._stepsPlugin[OneStepOfMultiSteps.Step.Step3.getStepIndex()];
        List<WorkshopDraftItem> items = (step3.draftItems == null) ? registry.getItems() : step3.draftItems;

        // 依赖完整性（服务端墙；processPreSaved 已校验一道，这里以最终 selected 集合为准再拦）
        List<String> violations = DraftDependencyValidator.validate(items);
        if (!violations.isEmpty()) {
            throw new IllegalStateException("勾选结果未通过依赖校验：" + String.join("；", violations));
        }

        GenerationBatch filtered = artifact.filterByAccepted(items);
        Set<String> acceptedWidgetTypes = filtered.widgets().stream()
                .map((w) -> w.getClass().getName()).collect(Collectors.toSet());
        com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage rebuiltPage //
                = new ComponentFactory().buildDefaultPage( //
                filtered.widgets(), artifact.widgetProfiles().values().stream()
                        .filter((p) -> acceptedWidgetTypes.contains(p.widgetType()))
                        .collect(Collectors.toList()));

        // ⚠️ manipuldateProcess 运行在保存请求线程，ThreadLocal IPluginContext 就绪
        //（noSaveStore → 本方法同步调用），ComponentFactory.persist 直接取
        List<String> persisted = new ComponentFactory().persist(filtered, rebuiltPage,
                meta.getDomain(), step1.name, pluginContext, null);

        logger.info("workshop module [{}] AI draft persisted: {} identities, artifacts: {}",
                step1.name, persisted.size(), artifact.describeSummary());

        // 落盘成功后注销草稿注册器（Infer 同款收尾）
        registry.dispose();
    }

    @Override
    public ManipulateStateSummary manipulateStatusSummary() {
        final StringBuilder summary = new StringBuilder("已经开启Workshop功能");
        return new ManipulateStateSummary(
                Collections.singletonList(IManipulateStatus.create("正常"))
                , summary.toString(), true);
    }

    /**
     * 'ontology/:domainName/workshop/:moduleId'
     * example：效果： http://localhost:4200/ontology/test/workshop/test/page/bfa98bab-555b-415b-bea3-9556c8caa7a6
     * 编辑：  http://localhost:4200/ontology/test/workshop/test/edit
     *
     * @return
     */
    @Override
    public List<PayloadLink> manipulateManagerPath() {
        return List.of(
                new PayloadLink("打开页面", "/ontology/" + this.ontologyDomain + "/workshop/" + this.name)
                , new PayloadLink("Workshop编辑", "/ontology/" + this.ontologyDomain + "/workshop/" + this.name + "/edit"));
    }

    @Override
    public JSONObject describePlugin() {
        return Descriptor.getManipulateMeta(false, this);
    }

    @Override
    public void initialize() {

    }

    /**
     * @throws IllegalStateException name 为空 —— identity 字段没有值属于链路上的缺陷，
     *                               此处不兜底生成（取值恒为 {@link #name}，不做替换）
     */
    @Override
    public String identityValue() {
        // 向导创建的实例步骤已组装：以 Step1.name 为准（setSteps 已回拷到 this.name，
        // 这里再兜一层防御 copy 前被调用）；存量实例走 this.name
        if (this._stepsPlugin != null && this._stepsPlugin.length > 0 //
                && this._stepsPlugin[0] instanceof WorkshopModuleConfigStep step1 //
                && StringUtils.isNotEmpty(step1.name)) {
            return step1.name;
        }
        if (this.name == null) {
            throw new IllegalStateException("WorkshopModule name can not be null");
        }
        return this.name;
    }

    // 业务方法
    public void addPage(WorkshopPage page) {
        if (pages == null) {
            pages = new ArrayList<>();
        }
        pages.add(page);
        this.updatedAt = LocalDateTime.now();
    }

    public void addVariable(WorkshopVariable variable) {
        if (variables == null) {
            variables = new ArrayList<>();
        }
        variables.add(variable);
        this.updatedAt = LocalDateTime.now();
    }

    public void addOverlay(WorkshopOverlay overlay) {
        if (overlays == null) {
            overlays = new ArrayList<>();
        }
        overlays.add(overlay);
        this.updatedAt = LocalDateTime.now();
    }

    /**
     * page-get 的寻址参数名 —— 装的是 {@link WorkshopPage#id}（UUID）。
     * <p>
     * 页面一律按 id 寻址：name 是可编辑的显示名，不能作为查表键。
     */
    public static final String PARAM_PAGE_ID = "pageId";

    /**
     * 快照里的页面数组键名
     */
    public static final String KEY_PAGES = "pages";

    /**
     * workshop_ai_generate：requirementDesc 长度上限（prompt 原料防滥用）
     */
    public static final int AI_GENERATE_REQUIREMENT_MAX_LEN = 2000;
    /**
     * workshop_ai_generate：SSE 等待上限（分钟）——多轮 LLM 生成的长任务收敛点
     */
    public static final int AI_GENERATE_MAX_WAIT_MINUTES = 30;
    /**
     * 快照里的浮层数组键名
     */
    public static final String KEY_OVERLAYS = "overlays";
    /**
     * 快照里的顶层分区数组键名（子分区嵌在父 section 的 {@code childSections} 里）
     */
    public static final String KEY_SECTIONS = "sections";
    /**
     * 快照里的 widget 数组键名
     */
    public static final String KEY_WIDGETS = "widgets";
    /**
     * 快照里的<b>页头</b> widget 数组键名。
     *
     * <p>单独成段而不是并进 {@link #KEY_WIDGETS}：页头 widget 的 {@code sectionId} 是哨兵
     * （{@link WorkshopWidget#HEADER_SECTION_ID}），与 section 内 widget 的归属校验规则不同
     * （{@code parseWidgets} 要求 sectionId 是已知 section）。分成两段，两条解析路径各自
     * 只做自己能做的校验，不用在一个方法里分支。
     *
     * <p>实体本身依旧落在 {@code widgets/{id}.xml}，两段的 id 在同一个命名空间里（
     * {@code knownWidgetIds} 覆盖两者），因此不可能出现「同一 id 既属于页头又属于某 section」。
     */
    public static final String KEY_HEADER_WIDGETS = "headerWidgets";
    public static final String KEY_WIDGETS_DESC = "widgetsDesc";
    /**
     * section 的父容器信封字段（不是 {@code @FormField}，故与 {@code vals} 平级）
     */
    public static final String KEY_PARENT_ID = "parentId";
    public static final String KEY_PARENT_TYPE = "parentType";
    /**
     * widget 的所属 section 信封字段（同上，不是 {@code @FormField}）
     */
    public static final String KEY_SECTION_ID = "sectionId";
    /**
     * widget 的显示配置信封字段（同上，不是 {@code @FormField}）。
     *
     * <p>值是独立的插件实体 {@code {impl, vals}}，服务端按 widget id 落盘到
     * {@code widgets/{widgetId}_display.xml}；GET 时由 {@code loadLayout} 回填。
     * 前端没有改动过 Display 时不会带这个键 —— 对应「从未配置过」。
     *
     * <p>两个方向上的 {@code impl} 都由服务端决定（{@link AbstractWidgetDisplayConfig#configClazzOf}）：
     * GET 下发的是目标 impl，POST 收到的 impl 会被覆写后再解析 ——
     * 完整 / 精简由 widget 类型决定，用户不能选。
     *
     * <p>同理，{@code vals.widgetId}（显示配置的 identity）也由服务端按当前 widget id 覆写，
     * 不采信请求体 —— 见 {@code parseWidgetDisplay}。
     */
    public static final String KEY_DISPLAY_CONFIG = "displayConfig";

    /**
     * 显示配置的身份字段名（= {@link AbstractWidgetDisplayConfig#widgetId}）
     */
    static final String KEY_WIDGET_ID = "widgetId";

    /**
     * delta 每个段的增量数组键名 / 删除数组键名
     */
    public static final String KEY_UPSERTS = "upserts";
    public static final String KEY_DELETES = "deletes";
    /**
     * 实体信封字段：父容器内序号。delta 路径以它为准，服务端不做顺序归一化。
     */
    public static final String KEY_SORT_ORDER = "sortOrder";
    /**
     * delta 应用之后的完整 id / name 集合 —— 服务端据此校验归属与重命名。
     * 子分区 id 不在文件名里，服务端无法自行枚举，只能由客户端给出。
     */
    public static final String KEY_KNOWN_PAGE_IDS = "knownPageIds";
    public static final String KEY_KNOWN_OVERLAY_IDS = "knownOverlayIds";
    public static final String KEY_KNOWN_SECTION_IDS = "knownSectionIds";
    public static final String KEY_KNOWN_WIDGET_IDS = "knownWidgetIds";

    /**
     * 按 id 查页面（精确匹配，不做归一化 —— id 是前端生成的 UUID）。
     */
    public WorkshopPage findPageById(String pageId) {
        if (pages == null || StringUtils.isEmpty(pageId)) return null;
        return pages.stream()
                .filter(p -> pageId.equals(p.id))
                .findFirst()
                .orElse(null);
    }

    public WorkshopVariable findVariableByName(String variableName) {
        if (variables == null) return null;
        String normalized = WorkshopVariable.normalizeName(variableName);
        return variables.stream()
                .filter(v -> WorkshopVariable.normalizeName(v.getName()).equals(normalized))
                .findFirst()
                .orElse(null);
    }

    // Getters & Setters
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getCreatedBy() {
        return createdBy;
    }

    public void setCreatedBy(String createdBy) {
        this.createdBy = createdBy;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    public String getUpdatedBy() {
        return updatedBy;
    }

    public void setUpdatedBy(String updatedBy) {
        this.updatedBy = updatedBy;
    }

    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(LocalDateTime updatedAt) {
        this.updatedAt = updatedAt;
    }


    /**
     * Workshop Module CRUD 操作的 Descriptor 路由基类
     * <p>
     * 通过 PluginAction.doDescriptionProcess() 路由，遵从 OCP 原则：
     * 新的 Module 类型可以提供自己的 Descriptor 子类来定制行为，
     * 无需改动 tis-console 抽象层的 OntologyAction。
     * <p>
     * 支持的 type 值：get | list | update | delete | module-apply | module-save |
     * page-get | page-list | header-get | header-update |
     * variable_get | variable_list | variable_delete | variable_compute | workshop_ai_generate
     * <p>
     * 注意模块族操作（get / list / update / delete / page-* / header-* / module-*）
     * 读模块名的参数键是 {@code name}；变量族操作（variable-*）沿用
     * {@link WorkshopVariable#PARAM_MODULE_NAME}（键为 {@code workshop}）。
     * <p>
     * 使用方式（前端 URL）：
     * <pre>
     * POST /coredefine/corenodemanage.ajax
     *   ?event_submit_do_description_process=y
     *   &amp;action=plugin_action
     *   &amp;impl=com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule
     *   &amp;type=get | list | update | delete | page-get | ... | variable_list | ...
     *   &amp;ontologyDomainId={domainId}
     *   &amp;name={moduleName}
     * </pre>
     *
     * @see com.qlangtech.tis.extension.Descriptor#httpProcess(IControlMsgHandler, IPluginContext, Context)
     * @see com.qlangtech.tis.plugin.ontology.impl.infer.BasicInfterExecuteDesc 参考模式
     */
    // ⚠️ 搁置：@TISExtension 已摘掉（前端「技能」菜单不再出现本 Desc；重新启用 = 注解加回，
    // 届时 displayName 需与普通版 WorkshopModule.DefaultDescriptor 区分）
    public static class DefaultDescriptor extends WorkshopModule.DefaultDescriptor //
            implements MultiStepsSupportHostDescriptor<WorkshopModuleWithInfer> {

        @Override
        public String getDisplayName() {
            return "Workshop";
        }

        // ==============================================================
        //  step-22：多步骤向导（创建 = 配置 → AI 提示词 → 预览确认）
        // ==============================================================

        @Override
        public Class<WorkshopModuleWithInfer> getHostClass() {
            return WorkshopModuleWithInfer.class;
        }

        @Override
        public List<OneStepOfMultiSteps.BasicDesc> getStepDescriptionList() {
            return List.of(new com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopModuleConfigStep.Desc() //
                    , new com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopAIGeneratePromptStep.Desc() //
                    , new com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopAIGeneratePreviewStep.Desc());
        }

        /**
         * 整个向导期间每次提交都回传的上下文（stepExecContext）；domain 从 plugin
         * meta 透传给前端，供 Step3 预览组件构造 SSE / 重跑请求的 query 参数。
         */
        @Override
        public void appendExternalProps(JSONObject multiStepsCfg) {
            try {
                OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta();
                multiStepsCfg.put(OntologyDomain.NAME_ONTOLOGY_DOMAIN, meta.getDomain());
            } catch (Exception e) {
                // meta 缺失（如纯读路径）不阻断 descriptor 渲染
                logger.debug("appendExternalProps skip: {}", e.getMessage());
            }
        }

        @Override
        public EndType getEndType() {
            return EndType.OntologyWorkshop;
        }

        @Override
        public boolean isManipulateStorable() {
            return true;
        }

        @Override
        public String shortComment() {
            return "开启Workshop功能";
        }

        /**
         * 按 type 参数分派：AI 端点自留，其余透传父类（非 AI 端点全部在
         * {@link WorkshopModule.DefaultDescriptor}）
         */
        @Override
        public void httpProcess(IControlMsgHandler msgHandler,
                                IPluginContext pluginContext,
                                Context context) throws Exception {
            String type = msgHandler.getString("type");
            try {
                if ("workshop_ai_generate".equals(type)) {
                    doWorkshopAIGenerate(msgHandler, pluginContext, context);
                    return;
                }
                super.httpProcess(msgHandler, pluginContext, context);
            } catch (WorkshopFormParserException e) {

                JSONObject targetPlugin = new JSONObject(Map.of(IdentityName.PLUGIN_IDENTITY_NAME, e.getPrimaryIDVal(), "targetType", e.getExpectedType()));

                msgHandler.setBizResult(context, targetPlugin);
                return;
            } catch (Exception e) {
                // 不要将异常吃掉，不然终端排查错误非常困难
                // pluginContext.addErrorMessage(context, "操作失败: " + e.getMessage());
                throw e;
            }
        }

        public static final WorkshopModuleService workshopModuleSvc = new WorkshopModuleService();

        /**
         * 子类通过此方法提供 WorkshopModuleService 实例（可覆盖以注入 Mock 或定制实现）
         */
        protected WorkshopModuleService createModuleService() {
            return workshopModuleSvc;
        }

        // ==================================================================
        //  具体操作
        // ==================================================================

//        private void doCreate(IControlMsgHandler msgHandler,
//                              IPluginContext pluginContext,
//                              Context context) {
//            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
//            String moduleName = msgHandler.getString("name");
//            String description = msgHandler.getString("description");
//
//            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
//                //  pluginContext.addErrorMessage(context, "参数 'ontologyDomainId' 和 'name' 不能为空");
//                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
//            }
//
//            String userName = pluginContext.getLoginUser().getName();
//            WorkshopModuleService svc = createModuleService();
//            WorkshopModule created = svc.createModule(moduleName, description, ontologyDomainId, userName);
//
//            JSONObject result = new JSONObject();
//            result.put(IAjaxResult.KEY_SUCCESS, true);
//            result.put("module", toResultJSON(created));
//            pluginContext.setBizResult(context, result);
//        }

        private void doGet(IControlMsgHandler msgHandler,
                           IPluginContext pluginContext,
                           Context context) throws Exception {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
            }

            WorkshopModuleService svc = createModuleService();
            WorkshopModule module = svc.getModule(ontologyDomainId, moduleName);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            JSONObject moduleJson = toResultJSON(module);

            // Load pages from independent storage (pages is transient)
            List<WorkshopPage> pages = module.loadAllPage();
            if (!pages.isEmpty()) {
                JSONArray pagesJson = new JSONArray();
                for (WorkshopPage p : pages) {
                    // 统一走 pageToJSON：它带 id（UUID 主键）。前端建 section 时
                    // section.parent.parentId 要写页面 id，这里漏下发 id 会让新 section 的归属悬空。
                    JSONObject pj = pageToJSON(p);
                    pj.put("moduleId", module.getId());
                    pagesJson.add(pj);
                }
                moduleJson.put("pages", pagesJson);
            }

            // header 同样来自独立存储（header 是 transient），但它与 pages 不一样、
            // 是单个对象而非数组，直接下发对象即可。
            // 不回填时前端 module-container 的 *ngIf="module.header?.visible" 恒为 false，
            // <app-workshop-header> 整块不渲染。
            if (module.header != null) {
                moduleJson.put("header", headerToJSON(module.header, moduleName));
            }

            // 变量同样来自独立存储（variables 是 transient），且下发 {impl, vals} 形态
            // 以便前端回填插件表单，因此不能像 pages 那样手写 JSON
            List<WorkshopVariable> variables = module.variables == null
                    ? Collections.emptyList() : module.variables;
            if (!variables.isEmpty()) {
                JSONArray variablesJson = new JSONArray();
                for (WorkshopVariable v : variables) {
                    JSONObject vj = WorkshopVariable.toVariableJSON(v);
                    vj.put("moduleId", module.getId());
                    variablesJson.add(vj);
                }
                moduleJson.put("variables", variablesJson);
            }

            // overlays / sections / widgets 同理来自独立存储（模块 XML 里只有 module 自己的字段）。
            // 一律下发 GET 形态的 item JSON（{impl, displayName, vals}），前端据此重建可编辑的 Item；
            // 归属关系不是表单字段，因此作为信封字段与 vals 平级下发。
            attachLayoutJSON(module, moduleJson);

            result.put("module", moduleJson);
            pluginContext.setBizResult(context, result);
        }

        /**
         * 把模块加载后的树（page.sections / overlay.sections / section.widgets）投影成 GET 形态 JSON。
         * <p>
         * 以「树」而不是「存储目录」为准：孤立无主的 section / widget（父容器已删）不在这里出现。
         * 增量保存（{@code module-apply}）下它们由客户端的显式 delete 列表清理；
         * 只有回退到整对象快照（{@code module-save}）时才按快照差集删除。
         */
        private static void attachLayoutJSON(WorkshopModule module, JSONObject moduleJson) throws Exception {
            List<WorkshopOverlay> overlays = module.overlays == null
                    ? Collections.emptyList() : module.overlays;
            JSONArray overlaysJson = new JSONArray();
            for (WorkshopOverlay overlay : overlays) {
                overlaysJson.add(new DescribableJSON<>(overlay).getItemJson());
            }
            moduleJson.put(KEY_OVERLAYS, overlaysJson);

            List<WorkshopSection> topSections = new ArrayList<>();
            if (module.pages != null) {
                for (WorkshopPage page : module.pages) {
                    if (page.sections != null) {
                        topSections.addAll(page.sections);
                    }
                }
            }
            for (WorkshopOverlay overlay : overlays) {
                if (overlay.sections != null) {
                    topSections.addAll(overlay.sections);
                }
            }

            JSONArray sectionsJson = new JSONArray();
            JSONArray widgetsJson = new JSONArray();
            // LinkedHashSet：descriptor 的下发顺序要稳定。HashSet 每次响应 key 顺序都可能不同，
            // 对比响应/快照时会误以为「配置变了」，也不好写断言。
            final Set<Descriptor> widgetDescs = Sets.newLinkedHashSet();
            for (WorkshopSection section : topSections) {
                JSONObject sectionJson = new DescribableJSON<>(section).getItemJson();
                WorkshopCptParentId parent = Objects.requireNonNull(section.parent,
                        "section " + section.identityValue() + " parent can not be null");
                sectionJson.put(KEY_PARENT_ID, parent.parentId);
                sectionJson.put(KEY_PARENT_TYPE, parent.parentType.getLiteral());
                sectionsJson.add(sectionJson);

                appendWidgetsJSON(section, widgetsJson, widgetDescs);
                // 子分区本身嵌套在父 section 的 childSections 里，但它挂的 widget 同样是
                // 独立落盘的实体 —— 漏下发会让这些 widget 在前端消失，且下一次快照保存时
                // 被差集删除。
                if (section.childSections != null) {
                    for (SectionChild child : section.childSections) {
                        appendWidgetsJSON(child, widgetsJson, widgetDescs);
                    }
                }
            }
            moduleJson.put(KEY_SECTIONS, sectionsJson);
            moduleJson.put(KEY_WIDGETS, widgetsJson);

            // 页头 widget 单独成段（信封 sectionId 是哨兵）。漏下发的话前端拿不到它们，
            // 下一次保存时 headerWidgets 段为空，等于把用户的页头导航条静默删掉。
            // 它们的 descriptor 并入同一个 KEY_WIDGETS_DESC —— 前端只维护一份「类型 → 完整表单定义」。
            JSONArray headerWidgetsJson = new JSONArray();
            appendWidgetListJSON(module.headerWidgets, WorkshopWidget.HEADER_SECTION_ID,
                    headerWidgetsJson, widgetDescs);
            moduleJson.put(KEY_HEADER_WIDGETS, headerWidgetsJson);

            if (!widgetDescs.isEmpty()) {
                moduleJson.put(KEY_WIDGETS_DESC,
                        new DefaultDescriptorsJSON(Lists.newArrayList(widgetDescs)).getDescriptorsJSON());
            }
        }

        /**
         * 把一个 section（顶层或子分区）的 widget 追加到下发数组，并带上归属信封字段。
         *
         * @param widgetDescs 顺带收集这些 widget 用到的 descriptor，供 {@link #KEY_WIDGETS_DESC} 下发
         */
        private static void appendWidgetsJSON(AbstractWorkshopSection section, JSONArray widgetsJson,
                                              Set<Descriptor> widgetDescs)
                throws Exception {
            if (section.widgets == null) {
                return;
            }
            appendWidgetListJSON(section.widgets, section.identityValue(), widgetsJson, widgetDescs);
        }

        /**
         * 把一批 widget 投影成 GET 形态 JSON —— section 内与页头共用（差别只有信封
         * {@code sectionId}：前者是 section 自己的 id，后者是哨兵）。
         *
         * @param envelopeSectionId 写进信封 {@link #KEY_SECTION_ID} 的值
         * @param widgetDescs       顺带收集这些 widget 用到的 descriptor，供 {@link #KEY_WIDGETS_DESC} 下发
         */
        private static void appendWidgetListJSON(List<WorkshopWidget> widgets, String envelopeSectionId,
                                                 JSONArray widgetsJson, Set<Descriptor> widgetDescs)
                throws Exception {
            if (widgets == null) {
                return;
            }
            for (WorkshopWidget widget : widgets) {
                JSONObject widgetJson = widgetToJSON(widget);
                // getDescriptor() 找不到时返回 null（插件被卸载/迁移的存量 widget）。
                // 收集进来会让 DefaultDescriptorsJSON 在构造时 NPE，整个模块 GET 直接 500 ——
                // 宁可让那个 widget 在前端降级成占位，也不能让整页打不开。
                Descriptor widgetDesc = widget.getDescriptor();
                if (widgetDesc != null) {
                    widgetDescs.add(widgetDesc);
                }
                // 归属以「实际挂载位置」为准，不采信 widget.sectionId：两者在正常数据上一致，
                // 而信封写错了会让前端把 widget 挂到错误的父容器下（且下一次保存原样回传）。
                widgetJson.put(KEY_SECTION_ID, envelopeSectionId);
                if (widget.display != null) {
                    // ⚠️ 这段**不是**上一行 `widgetToJSON()` 的重复：那行只序列化 widget 的
                    // `@FormField`（id / title / conditionalVisibility + 各子类字段），而显示
                    // 配置是独立落盘的插件实体（widgets/{id}_display.xml），在 widget 上挂的是
                    // `WorkshopWidget#display` —— 一个 transient、**无** @FormField 的字段，
                    // 框架的 `Descriptor.getPropertyTypes()` 压根看不到它，因此不会进 `vals`。
                    // 两处 put 的是同一个 JSON 对象上互不重叠的两个键（vals 与信封字段）；
                    // 删掉这里 = displayConfig 彻底不下发，前端 resolveWidgetDisplay 恒返回 {}，
                    // 所有 widget 的宽高静默回退到兜底值。前端读的是 raw.displayConfig
                    // （与 sectionId 同级的信封字段，见 layout-hydration.ts），不是 vals。
                    widgetJson.put(KEY_DISPLAY_CONFIG, widgetDisplayToJSON(widget.display));
                }
                widgetsJson.add(widgetJson);
            }
        }

        /**
         * widget 的 item JSON。
         * <p>
         * {@link WorkshopWidget} 的扩展点类型是 {@code IWorkshopWidget}（即
         * {@code Describable<IWorkshopWidget>}），不满足 {@link DescribableJSON} 的
         * {@code T extends Describable<T>} 约束，故这里用裸类型构造 —— 运行期行为与正常路径一致。
         */
        @SuppressWarnings({"rawtypes", "unchecked"})
        private static JSONObject widgetToJSON(WorkshopWidget widget) throws Exception {
            return new DescribableJSON(widget, widget.getDescriptor()).getItemJson();
        }

        /**
         * 显示配置的 item JSON —— 与 {@link #widgetToJSON} 同因（扩展点类型是接口而非自身）。
         */
        @SuppressWarnings({"rawtypes", "unchecked"})
        private static JSONObject widgetDisplayToJSON(AbstractWidgetDisplayConfig display) throws Exception {
            return new DescribableJSON(display, display.getDescriptor()).getItemJson();
        }

        private void doList(IControlMsgHandler msgHandler,
                            IPluginContext pluginContext,
                            Context context) {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");

            if (StringUtils.isEmpty(ontologyDomainId)) {
//                pluginContext.addErrorMessage(context, "参数 'ontologyDomainId' 不能为空");
//                return;
                throw new IllegalStateException("param 'ontologyDomainId'  can not be empty");
            }

            WorkshopModuleService svc = createModuleService();
            List<WorkshopModule> modules = svc.listModules(ontologyDomainId);

            List<JSONObject> jsonList = modules.stream()
                    .map(DefaultDescriptor::toResultJSON)
                    .collect(Collectors.toList());

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("modules", new JSONArray(jsonList));
            result.put("total", jsonList.size());
            pluginContext.setBizResult(context, result);
        }

        private void doUpdate(IControlMsgHandler msgHandler,
                              IPluginContext pluginContext,
                              Context context) {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");
            String description = msgHandler.getString("description");

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
//                pluginContext.addErrorMessage(context, "参数 'ontologyDomainId' 和 'name' 不能为空");
//                return;
                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
            }

            WorkshopModuleService svc = createModuleService();
            WorkshopModule module = svc.getModule(ontologyDomainId, moduleName);

            if (StringUtils.isNotEmpty(description)) {
                module.description = description;
            }

            String userName = pluginContext.getLoginUser().getName();
            WorkshopModule updated = svc.updateModule(ontologyDomainId, moduleName, module, userName);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("module", toResultJSON(updated));
            pluginContext.setBizResult(context, result);
        }

        private void doDelete(IControlMsgHandler msgHandler,
                              IPluginContext pluginContext,
                              Context context) {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
//                pluginContext.addErrorMessage(context, "参数 'ontologyDomainId' 和 'name' 不能为空");
//                return;
                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
            }

            WorkshopModuleService svc = createModuleService();
            svc.deleteModule(ontologyDomainId, moduleName);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("message", "Workshop Module 已删除");
            pluginContext.setBizResult(context, result);
        }

        // ==================================================================
        //  WorkshopPage 独立存储
        //
        //  读写全部委托给 WorkshopPageStore（存储路径
        //  ontology/{domain}/workshop/{moduleName}/pages/{pageId}.xml）。
        //  页面属于模块，故所有读写都必须带 moduleName —— domain 级列表没有意义。
        //
        //  写入入口：module-apply（增量，主路径，只写变化的页面 + 显式删除）与
        //  module-save（无增量基准时的兜底整对象快照，按 id 覆盖写并删除快照中不存在的
        //  文件）。不再提供逐字段的 page-update —— 字段 patch 需要服务端
        //  read-modify-write，合并顺序与并发都不可控。
        // ==================================================================

        /**
         * page-get: 查询单个 Page
         */
        private void doPageGet(IControlMsgHandler msgHandler,
                               IPluginContext pluginContext,
                               Context context) {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");
            String pageId = msgHandler.getString(PARAM_PAGE_ID);

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)
                    || StringUtils.isEmpty(pageId)) {
                throw new IllegalStateException("param 'ontologyDomainId', 'name' and '"
                        + PARAM_PAGE_ID + "' can not be empty");
            }
            WorkshopPage page = WorkshopPage.loadPage(ontologyDomainId, moduleName, pageId);
            if (page == null) {
                pluginContext.addErrorMessage(context, "Page not found: " + pageId);
                return;
            }

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("page", pageToJSON(page));
            pluginContext.setBizResult(context, result);
        }

        /**
         * page-list: 列出模块下的所有 Page
         */
        private void doPageList(IControlMsgHandler msgHandler,
                                IPluginContext pluginContext,
                                Context context) {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
            }

            List<WorkshopPage> pages = WorkshopPage.loadAll(ontologyDomainId, moduleName);

            JSONArray pagesJson = new JSONArray();
            for (WorkshopPage p : pages) {
                pagesJson.add(pageToJSON(p));
            }

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("pages", pagesJson);
            result.put("total", pagesJson.size());
            pluginContext.setBizResult(context, result);
        }

        /**
         * module-save: 以客户端快照覆盖保存模块子实体。
         *
         * <p>快照包含四类实体，每一类都是<b>完整对象</b>、以其自身数组顺序表达同层顺序：
         * <ul>
         *   <li>{@code pages}：{@code item.project()} 投影后的 POST 项，另带信封 {@code sortOrder}</li>
         *   <li>{@code overlays}：同上</li>
         *   <li>{@code sections}：同上，另带信封字段 {@code parentId} / {@code parentType}；
         *       子分区嵌在各自 {@code childSections} 字段里，不单独出现</li>
         *   <li>{@code widgets}：同上，另带信封字段 {@code sectionId}</li>
         * </ul>
         * 四类实体统一由 {@link WorkshopFormParser} 解析并校验（{@code AttrValMap} +
         * {@code validateWithScope(STRICT)} + {@code newInstance()}），与配置面板提交的表单
         * 走同一条链路。服务端不做字段合并，逐实体覆盖写，再删掉快照里已不存在的文件。
         * section / overlay / widget 的写盘由实例自己完成
         * （{@link IStoreSelfManagement#manipuldateProcess}），与标准 {@code plugin_action}
         * 保存链路共用同一条路径。
         *
         * <p>请求示例（路由参数在 query string，快照是 <b>JSON body</b>）：
         * <pre>
         *   POST ...?type=module-save&amp;ontologyDomainId=xxx&amp;name=moduleName
         *   body: {"pages":[...],"overlays":[...],"sections":[...],"widgets":[...]}
         * </pre>
         * {@code sortOrder} 以数组顺序为准（服务端按父容器归一化成 0..n-1），前端传来的值只作参考。
         */
        private void doSaveModule(IControlMsgHandler msgHandler,
                                  IPluginContext pluginContext,
                                  Context context) throws WorkshopFormParserException {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
            }

            JSONObject snapshot = pluginContext.getJSONPostContent();
            if (snapshot == null || !snapshot.containsKey(KEY_PAGES)) {
                throw new IllegalStateException("json body must contain '" + KEY_PAGES + "'");
            }

            // ---- 解析与校验：四段全部完成之后才开始写盘 ----
            // 任何一段不合法（必填 / 枚举 / 子表单）都会在这里抛错，磁盘不会留下半写状态。
            // 页面先解析：section 的 parentId 校验以「快照里的页面」为准，数组顺序也决定页面序号。
            List<WorkshopPage> pages = parsePages(msgHandler, context,
                    snapshot.getJSONArray(KEY_PAGES), true);

            List<WorkshopOverlay> overlays = parseOverlays(msgHandler, context,
                    snapshot.getJSONArray(KEY_OVERLAYS), false);
            // 数组顺序即浮层顺序：排序键取常量，normalizeOrder 的稳定排序保持数组原序
            normalizeEntityOrder(overlays, o -> 0, (o, index) -> o.sortOrder = index);

            List<WorkshopSection> sections = parseSections(msgHandler, context,
                    snapshot.getJSONArray(KEY_SECTIONS), identities(pages), identities(overlays), false);
            normalizeSectionOrder(sections);

            List<WorkshopWidget> widgets = parseWidgets(msgHandler, context,
                    snapshot.getJSONArray(KEY_WIDGETS), collectSectionIds(sections), false);
            normalizeWidgetOrder(widgets);

            // 页头段：sectionId 一律归一成哨兵。数组顺序即页头内顺序。
            List<WorkshopWidget> headerWidgets = parseHeaderWidgets(msgHandler, context,
                    snapshot.getJSONArray(KEY_HEADER_WIDGETS));
            normalizeWidgetOrder(headerWidgets);

            // ---- 写盘 ----
            WorkshopPageStore pageStore = WorkshopPageStore.create(ontologyDomainId, moduleName);
            Set<String> removedPages = pageStore.replaceAll(pluginContext, Optional.of(context), pages);

            UploadPluginMeta selfManagementMeta =
                    AbstractWorkshopEntityStore.createSelfManagementMeta(ontologyDomainId, moduleName);

            persistEntities(overlays, selfManagementMeta, pluginContext, context);
            Set<String> removedOverlays = WorkshopOverlayStore.create(ontologyDomainId, moduleName)
                    .deleteNotIn(identities(overlays));

            persistEntities(sections, selfManagementMeta, pluginContext, context);
            Set<String> removedSections = WorkshopSectionStore.create(ontologyDomainId, moduleName)
                    .deleteNotIn(identities(sections));

            persistEntities(widgets, selfManagementMeta, pluginContext, context);
            persistEntities(headerWidgets, selfManagementMeta, pluginContext, context);
            // 差集删除必须按「section 内 + 页头」的并集算：只传 widgets 会把页头 widget 全删掉
            Set<String> allWidgetIds = new HashSet<>(identities(widgets));
            allWidgetIds.addAll(identities(headerWidgets));
            Set<String> removedWidgets = WorkshopWidgetStore.create(ontologyDomainId, moduleName)
                    .deleteNotIn(allWidgetIds);

            // 显示配置是独立实体：先写本轮带了 displayConfig 的，再把随 widget 一起消失的清掉
            WorkshopWidgetDisplayStore displayStore = WorkshopWidgetDisplayStore.create(ontologyDomainId, moduleName);
            persistWidgetDisplays(displayStore, pluginContext, context, widgets);
            persistWidgetDisplays(displayStore, pluginContext, context, headerWidgets);
            for (String removedWidgetId : removedWidgets) {
                displayStore.delete(pluginContext, Optional.of(context), removedWidgetId);
            }

            // 各 store 的 save/delete 已各自递增 generation，这里再兜一次底：
            // 即便将来某条写路径漏了失效，整模块保存后缓存也一定会重建
            invalidateWorkshopData(ontologyDomainId, moduleName);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("savedCount", pages.size());
            result.put("removedCount", removedPages.size());
            result.put(KEY_PAGES + "Count", pages.size());
            result.put(KEY_OVERLAYS + "Count", overlays.size());
            result.put(KEY_SECTIONS + "Count", sections.size());
            result.put(KEY_WIDGETS + "Count", widgets.size());
            result.put(KEY_HEADER_WIDGETS + "Count", headerWidgets.size());
            result.put("removed" + StringUtils.capitalize(KEY_OVERLAYS), removedOverlays.size());
            result.put("removed" + StringUtils.capitalize(KEY_SECTIONS), removedSections.size());
            result.put("removed" + StringUtils.capitalize(KEY_WIDGETS), removedWidgets.size());
            JSONArray pagesJson = new JSONArray();
            for (WorkshopPage p : pageStore.listAll()) {
                pagesJson.add(pageToJSON(p));
            }
            result.put(KEY_PAGES, pagesJson);
            pluginContext.setBizResult(context, result);
        }

        /**
         * module-apply: 增量提交 —— 只写本次编辑过的实体。
         *
         * <p>与 {@link #doSaveModule} 的整对象快照不同，这里<b>不做差集删除</b>：删除必须由
         * 客户端显式放进各段的 {@code deletes}。这样服务端写盘量与前端 diff 出来的改动量一致，
         * 也避免「快照里漏了一个实体，它的文件就被静默删掉」这类整对象提交固有的风险。
         *
         * <p>写入顺序（upsert pages → overlays → sections → widgets；delete 反向）保证：
         * 重命名时新实体先存在、删除时子实体先于父实体消失。
         *
         * <p>所有解析与校验都在写盘之前完成 —— 请求被拒绝时磁盘不发生变化。
         *
         * <p>路由参数（{@code ontologyDomainId} / {@code name}）在 query string，
         * delta 是 <b>JSON body</b>：载荷里有多层嵌套的 {@code descVal.vals}，走 body 才能由
         * {@code getJSONPostContent()} 以 {@code Feature.OrderedField} 解析，保住
         * MULTI_DESCRIBLE_PLUGIN 记录的行顺序（塞进 query 参数则只能拿到被打散的对象）。
         */
        private void doApplyModule(IControlMsgHandler msgHandler,
                                   IPluginContext pluginContext,
                                   Context context) throws WorkshopFormParserException {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
            }

            JSONObject delta = pluginContext.getJSONPostContent();
            if (delta == null) {
                throw new IllegalStateException("json body must be a delta object");
            }

            // known* 是「应用 delta 之后」的完整集合，不是基准、也不只是 upserts：
            // 子分区 id 不在文件名里，服务端无法自行枚举，只能由客户端给出。
            Set<String> knownPageIds = readKnownSet(delta, KEY_KNOWN_PAGE_IDS);
            Set<String> knownOverlayIds = readKnownSet(delta, KEY_KNOWN_OVERLAY_IDS);
            Set<String> knownSectionIds = readKnownSet(delta, KEY_KNOWN_SECTION_IDS);
            Set<String> knownWidgetIds = readKnownSet(delta, KEY_KNOWN_WIDGET_IDS);

            JSONObject pagesDelta = delta.getJSONObject(KEY_PAGES);
            List<WorkshopPage> pageUpserts = parsePages(msgHandler, context,
                    readUpserts(pagesDelta), false);
            Set<String> pageDeletes = readDeletes(pagesDelta);

            JSONObject overlaysDelta = delta.getJSONObject(KEY_OVERLAYS);
            List<WorkshopOverlay> overlayUpserts =
                    parseOverlays(msgHandler, context, readUpserts(overlaysDelta), true);
            Set<String> overlayDeletes = readDeletes(overlaysDelta);

            JSONObject sectionsDelta = delta.getJSONObject(KEY_SECTIONS);
            List<WorkshopSection> sectionUpserts = parseSections(msgHandler, context,
                    readUpserts(sectionsDelta), knownPageIds, knownOverlayIds, true);
            Set<String> sectionDeletes = readDeletes(sectionsDelta);

            JSONObject widgetsDelta = delta.getJSONObject(KEY_WIDGETS);
            List<WorkshopWidget> widgetUpserts = parseWidgets(msgHandler, context,
                    readUpserts(widgetsDelta), knownSectionIds, true);
            Set<String> widgetDeletes = readDeletes(widgetsDelta);

            // 页头段：与 section 内 widget 共用同一个 widget id 命名空间（knownWidgetIds），
            // 因此页头段的 upserts / deletes 直接并进上面那两套校验，不另设 known 集合。
            JSONObject headerWidgetsDelta = delta.getJSONObject(KEY_HEADER_WIDGETS);
            List<WorkshopWidget> headerWidgetUpserts = parseHeaderWidgets(msgHandler, context,
                    readUpserts(headerWidgetsDelta));
            Set<String> headerWidgetDeletes = readDeletes(headerWidgetsDelta);

            // ---- 校验（全部在写盘之前） ----
            Set<String> pageUpsertIds = identities(pageUpserts);
            Set<String> overlayUpsertIds = identities(overlayUpserts);
            Set<String> sectionUpsertIds = identities(sectionUpserts);
            Set<String> widgetUpsertIds = identities(widgetUpserts);
            widgetUpsertIds.addAll(identities(headerWidgetUpserts));
            // 两段的 deletes 各自校验之后合并，避免「同一 id 在两段里各删一次」
            Set<String> allWidgetDeletes = new HashSet<>(widgetDeletes);
            allWidgetDeletes.addAll(headerWidgetDeletes);

            assertUpsertsKnown(pageUpsertIds, knownPageIds, "page");
            assertUpsertsKnown(overlayUpsertIds, knownOverlayIds, "overlay");
            assertUpsertsKnown(sectionUpsertIds, knownSectionIds, "section");
            assertUpsertsKnown(widgetUpsertIds, knownWidgetIds, "widget");

            assertDeletesValid(pageDeletes, pageUpsertIds, knownPageIds, "page");
            assertDeletesValid(overlayDeletes, overlayUpsertIds, knownOverlayIds, "overlay");
            assertDeletesValid(sectionDeletes, sectionUpsertIds, knownSectionIds, "section");
            assertDeletesValid(allWidgetDeletes, widgetUpsertIds, knownWidgetIds, "widget");

            // routeId 是 URL 里的页面段，必须模块内唯一。增量只带 upserts，未变的页面不在
            // 数组里，所以这里要并上磁盘存量再查（见 assertUniqueRouteIdsAfterApply 的注释）。
            assertUniqueRouteIdsAfterApply(ontologyDomainId, moduleName, pageUpserts, pageDeletes);

            // 子分区随父 section 落盘：它们的 id 也必须在 knownSectionIds 里，
            // 否则该父 section 下的 widget 归属会悬空。
            for (WorkshopSection section : sectionUpserts) {
                if (section.childSections == null) {
                    continue;
                }
                for (SectionChild child : section.childSections) {
                    if (!knownSectionIds.contains(child.identityValue())) {
                        throw new IllegalStateException("child section '" + child.identityValue()
                                + "' of section '" + section.identityValue()
                                + "' is not in delta '" + KEY_KNOWN_SECTION_IDS + "'");
                    }
                }
            }

            WorkshopPageStore pageStore = WorkshopPageStore.create(ontologyDomainId, moduleName);
            WorkshopOverlayStore overlayStore = WorkshopOverlayStore.create(ontologyDomainId, moduleName);
            WorkshopSectionStore sectionStore = WorkshopSectionStore.create(ontologyDomainId, moduleName);
            WorkshopWidgetStore widgetStore = WorkshopWidgetStore.create(ontologyDomainId, moduleName);

            // 路径安全校验（含 "../" 穿越）：在写任何文件之前把非法 id 挡下来
            for (String pageId : pageDeletes) {
                pageStore.getPageFile(pageId);
            }
            for (String overlayId : overlayDeletes) {
                overlayStore.getEntityFile(overlayId);
            }
            for (String sectionId : sectionDeletes) {
                sectionStore.getEntityFile(sectionId);
            }
            for (String widgetId : allWidgetDeletes) {
                widgetStore.getEntityFile(widgetId);
            }

            // 只有发生删除时才做孤儿检查：把「客户端漏发子实体 delete」暴露在写入之前。
            if (!pageDeletes.isEmpty() || !overlayDeletes.isEmpty()
                    || !sectionDeletes.isEmpty() || !allWidgetDeletes.isEmpty()) {
                assertNoOrphans(ontologyDomainId, moduleName, pageDeletes, overlayDeletes,
                        sectionDeletes, allWidgetDeletes, sectionUpserts);
            }

            // ---- 写入：先 upsert（父 → 子），再 delete（子 → 父） ----
            UploadPluginMeta selfManagementMeta =
                    AbstractWorkshopEntityStore.createSelfManagementMeta(ontologyDomainId, moduleName);

            for (WorkshopPage page : pageUpserts) {
                pageStore.save(pluginContext, Optional.of(context), page);
            }
            persistEntities(overlayUpserts, selfManagementMeta, pluginContext, context);
            persistEntities(sectionUpserts, selfManagementMeta, pluginContext, context);
            persistEntities(widgetUpserts, selfManagementMeta, pluginContext, context);
            persistEntities(headerWidgetUpserts, selfManagementMeta, pluginContext, context);

            // 显示配置是独立实体：只写本轮带了 displayConfig 的那些（未带 = 该 widget 没配过 Display）
            WorkshopWidgetDisplayStore displayStore = WorkshopWidgetDisplayStore.create(ontologyDomainId, moduleName);
            persistWidgetDisplays(displayStore, pluginContext, context, widgetUpserts);
            persistWidgetDisplays(displayStore, pluginContext, context, headerWidgetUpserts);

            for (String widgetId : allWidgetDeletes) {
                // 先删子实体（display）再删父实体（widget），避免留下孤儿显示配置
                displayStore.delete(pluginContext, Optional.of(context), widgetId);
                widgetStore.delete(pluginContext, Optional.of(context), widgetId);
            }
            for (String sectionId : sectionDeletes) {
                sectionStore.delete(pluginContext, Optional.of(context), sectionId);
            }
            for (String overlayId : overlayDeletes) {
                overlayStore.delete(pluginContext, Optional.of(context), overlayId);
            }
            for (String pageId : pageDeletes) {
                pageStore.delete(pluginContext, Optional.of(context), pageId);
            }

            // 与 doSaveModule 一致：各 store 已递增，这里兜底保证整批 delta 后必然重建
            invalidateWorkshopData(ontologyDomainId, moduleName);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("upserted", counts(pageUpserts.size(), overlayUpserts.size(),
                    sectionUpserts.size(), widgetUpserts.size() + headerWidgetUpserts.size()));
            result.put("deleted", counts(pageDeletes.size(), overlayDeletes.size(),
                    sectionDeletes.size(), allWidgetDeletes.size()));
            pluginContext.setBizResult(context, result);
        }

        private static JSONObject counts(int pages, int overlays, int sections, int widgets) {
            JSONObject json = new JSONObject();
            json.put(KEY_PAGES, pages);
            json.put(KEY_OVERLAYS, overlays);
            json.put(KEY_SECTIONS, sections);
            json.put(KEY_WIDGETS, widgets);
            return json;
        }

        private static JSONArray readUpserts(JSONObject segment) {
            if (segment == null) {
                return new JSONArray();
            }
            JSONArray upserts = segment.getJSONArray(KEY_UPSERTS);
            return upserts == null ? new JSONArray() : upserts;
        }

        private static Set<String> readDeletes(JSONObject segment) {
            Set<String> deletes = new HashSet<>();
            if (segment == null) {
                return deletes;
            }
            JSONArray json = segment.getJSONArray(KEY_DELETES);
            if (json == null) {
                return deletes;
            }
            for (int i = 0; i < json.size(); i++) {
                String value = StringUtils.trimToNull(json.getString(i));
                if (value == null) {
                    throw new IllegalStateException("delta '" + KEY_DELETES + "[" + i + "]' can not be empty");
                }
                if (!deletes.add(value)) {
                    throw new IllegalStateException("delta '" + KEY_DELETES + "' contains duplicate: " + value);
                }
            }
            return deletes;
        }

        private static Set<String> readKnownSet(JSONObject delta, String key) {
            JSONArray json = delta.getJSONArray(key);
            Set<String> result = new HashSet<>();
            if (json == null) {
                return result;
            }
            for (int i = 0; i < json.size(); i++) {
                String value = StringUtils.trimToNull(json.getString(i));
                if (value == null) {
                    throw new IllegalStateException("delta '" + key + "[" + i + "]' can not be empty");
                }
                if (!result.add(value)) {
                    throw new IllegalStateException("delta '" + key + "' contains duplicate: " + value);
                }
            }
            return result;
        }

        private static void assertUpsertsKnown(Set<String> upserts, Set<String> known, String label) {
            for (String identity : upserts) {
                if (!known.contains(identity)) {
                    throw new IllegalStateException(label + " '" + identity
                            + "' is not in the post-delta known set (client and server out of sync)");
                }
            }
        }

        private static void assertDeletesValid(Set<String> deletes, Set<String> upserts,
                                               Set<String> known, String label) {
            for (String identity : deletes) {
                if (upserts.contains(identity)) {
                    throw new IllegalStateException(label + " '" + identity
                            + "' can not be upserted and deleted in the same delta");
                }
                if (known.contains(identity)) {
                    throw new IllegalStateException(label + " '" + identity
                            + "' is marked as deleted but still exists in the post-delta known set");
                }
            }
        }

        /**
         * 引用完整性检查：删除父实体时必须同时删除其子实体。
         *
         * <p>只检查「对被删实体的残留引用」，不检查历史孤儿 —— 增量保存不再做差集删除，
         * 旧的孤儿文件会一直留着（需要时另做一次维护型全量对账）。
         */
        private static void assertNoOrphans(String ontologyDomainId, String moduleName,
                                            Set<String> pageDeletes, Set<String> overlayDeletes,
                                            Set<String> sectionDeletes, Set<String> widgetDeletes,
                                            List<WorkshopSection> sectionUpserts) {
            List<WorkshopSection> storedSections = WorkshopSectionStore.create(
                    ontologyDomainId, moduleName).listAll();
            List<WorkshopWidget> storedWidgets = WorkshopWidgetStore.create(
                    ontologyDomainId, moduleName).listAll();

            // 被删 section 连同其子分区一起消失；父 section 被 upsert 时，旧子分区里
            // 没有出现在新数组中的记录同样消失。
            Set<String> vanishedSectionIds = new HashSet<>(sectionDeletes);
            Map<String, Set<String>> upsertChildIds = new LinkedHashMap<>();
            for (WorkshopSection section : sectionUpserts) {
                Set<String> childIds = new HashSet<>();
                if (section.childSections != null) {
                    for (SectionChild child : section.childSections) {
                        childIds.add(child.identityValue());
                    }
                }
                upsertChildIds.put(section.identityValue(), childIds);
            }
            for (WorkshopSection stored : storedSections) {
                String sectionId = stored.identityValue();
                Set<String> newChildIds = upsertChildIds.get(sectionId);
                if (!sectionDeletes.contains(sectionId) && newChildIds == null) {
                    continue;
                }
                if (stored.childSections == null) {
                    continue;
                }
                for (SectionChild child : stored.childSections) {
                    if (newChildIds == null || !newChildIds.contains(child.identityValue())) {
                        vanishedSectionIds.add(child.identityValue());
                    }
                }
            }

            for (WorkshopWidget widget : storedWidgets) {
                if (widgetDeletes.contains(widget.identityValue())) {
                    continue;
                }
                if (widget.sectionId != null && vanishedSectionIds.contains(widget.sectionId)) {
                    throw new IllegalStateException("widget '" + widget.identityValue()
                            + "' still refers to removed section '" + widget.sectionId
                            + "'; include it in delta '" + KEY_WIDGETS + "." + KEY_DELETES + "'");
                }
            }

            Set<String> sectionUpsertIds = upsertChildIds.keySet();
            for (WorkshopSection section : storedSections) {
                String sectionId = section.identityValue();
                if (sectionDeletes.contains(sectionId) || sectionUpsertIds.contains(sectionId)
                        || section.parent == null) {
                    continue;
                }
                if (section.parent.parentType == SectionParentType.PAGE
                        && pageDeletes.contains(section.parent.parentId)) {
                    throw new IllegalStateException("section '" + sectionId
                            + "' still refers to removed page '" + section.parent.parentId
                            + "'; include it in delta '" + KEY_SECTIONS + "." + KEY_DELETES + "'");
                }
                if (section.parent.parentType == SectionParentType.OVERLAY
                        && overlayDeletes.contains(section.parent.parentId)) {
                    throw new IllegalStateException("section '" + sectionId
                            + "' still refers to removed overlay '" + section.parent.parentId
                            + "'; include it in delta '" + KEY_SECTIONS + "." + KEY_DELETES + "'");
                }
            }
        }

        /**
         * 逐实体调用 {@link IStoreSelfManagement#manipuldateProcess} 完成落盘 ——
         * 这是「实例自管理」链路在快照保存里的入口，存储位置由元数据里的 domain + module 决定。
         */
        private static <T extends Describable<?> & IdentityName & IStoreSelfManagement> void persistEntities(
                List<T> entities, UploadPluginMeta selfManagementMeta,
                IPluginContext pluginContext, Context context) {
            for (T entity : entities) {
                entity.manipuldateProcess(pluginContext, selfManagementMeta, Optional.of(context));
            }
        }

        /**
         * 逐 widget 写显示配置 —— <b>只写本轮请求里带了 {@code displayConfig} 的那些</b>。
         *
         * <p>「没带」有两种含义，都按「不写」处理：该 widget 从未配置过 Display（不产生
         * {@code _display.xml}），或者本轮的差量里只改了 Widget 配置（已有文件保持原样）。
         */
        private static void persistWidgetDisplays(WorkshopWidgetDisplayStore displayStore,
                                                  IPluginContext pluginContext, Context context,
                                                  List<WorkshopWidget> widgets) {
            for (WorkshopWidget widget : widgets) {
                if (widget.display != null) {
                    // 落盘文件名由 display.widgetId 决定 —— 以所属 Widget 为准再对一次，
                    // 防「归一或解析时把身份带丢」让文件落到 null_display.xml 上
                    widget.display.widgetId = widget.identityValue();
                    displayStore.save(pluginContext, Optional.of(context), widget.display);
                }
            }
        }

        private static <T extends IdentityName> Set<String> identities(List<T> entities) {
            Set<String> ids = new HashSet<>();
            for (T entity : entities) {
                ids.add(entity.identityValue());
            }
            return ids;
        }

        /**
         * 按快照数组顺序压实同层序号。{@code sortOrder} 的语义是「父容器内序号」，
         * 因此只对同一个父容器内的兄弟做归一化。
         */
        private static <T> void normalizeEntityOrder(List<T> entities,
                                                     java.util.function.ToIntFunction<T> sortOrder,
                                                     java.util.function.ObjIntConsumer<T> setter) {
            AbstractWorkshopSection.normalizeOrder(entities, sortOrder, setter);
        }

        /**
         * section 按父容器（{@code parentType + parentId}）分组后各自压实为 0..n-1。
         */
        private static void normalizeSectionOrder(List<WorkshopSection> sections) {
            Map<String, List<WorkshopSection>> grouped = new LinkedHashMap<>();
            for (WorkshopSection section : sections) {
                String groupKey = section.parent.parentType.getLiteral() + ":" + section.parent.parentId;
                grouped.computeIfAbsent(groupKey, k -> new ArrayList<>()).add(section);
            }
            for (List<WorkshopSection> group : grouped.values()) {
                normalizeEntityOrder(group, s -> 0, (s, index) -> s.sortOrder = index);
            }
        }

        /**
         * widget 按所属 section 分组后各自压实为 0..n-1。
         */
        private static void normalizeWidgetOrder(List<WorkshopWidget> widgets) {
            Map<String, List<WorkshopWidget>> grouped = new LinkedHashMap<>();
            for (WorkshopWidget widget : widgets) {
                grouped.computeIfAbsent(widget.sectionId, k -> new ArrayList<>()).add(widget);
            }
            for (List<WorkshopWidget> group : grouped.values()) {
                normalizeEntityOrder(group, w -> 0, (w, index) -> w.sortOrder = index);
            }
        }

        /**
         * 解析快照里的 overlay 数组。元素是 POST 形态的 item（{@code {impl, vals}}）。
         */
        private static List<WorkshopOverlay> parseOverlays(IControlMsgHandler msgHandler, Context context,
                                                           JSONArray overlaysJson,
                                                           boolean sortOrderFromEnvelope) throws WorkshopFormParserException {
            List<WorkshopOverlay> overlays = new ArrayList<>();
            if (overlaysJson == null) {
                return overlays;
            }
            Set<String> ids = new HashSet<>();
            for (int i = 0; i < overlaysJson.size(); i++) {
                JSONObject itemJson = overlaysJson.getJSONObject(i);
                WorkshopOverlay overlay = parseEntity(msgHandler, context,
                        itemJson, "overlay[" + i + "]", WorkshopOverlay.class);
                if (!ids.add(overlay.identityValue())) {
                    throw new IllegalStateException("duplicate overlay id: " + overlay.identityValue());
                }
                if (sortOrderFromEnvelope) {
                    // delta 路径不做顺序归一化：序号是客户端当前实体上的权威值
                    overlay.sortOrder = readEnvelopeSortOrder(itemJson, "overlay[" + overlay.identityValue() + "]");
                }
                overlays.add(overlay);
            }
            return overlays;
        }

        /**
         * 读取实体信封上的 {@code sortOrder}。delta 路径要求它必填 —— 服务端不再按数组
         * 顺序重新归一化，缺失或非法会让排序静默错乱。
         */
        private static int readEnvelopeSortOrder(JSONObject itemJson, String label) {
            Integer sortOrder = itemJson.getInteger(KEY_SORT_ORDER);
            if (sortOrder == null || sortOrder < 0) {
                throw new IllegalStateException(label + " envelope '" + KEY_SORT_ORDER
                        + "' must be a non-negative integer");
            }
            return sortOrder;
        }

        /**
         * 解析快照里的顶层 section 数组，并从信封字段回填归属（{@code parent}）。
         * <p>
         * {@code parent} 不是表单字段，前端不编辑它；归属由快照信封携带、在这里回填，
         * 然后由 {@link AbstractWorkshopSection#beforeSaved} 校验非空。
         */
        private static List<WorkshopSection> parseSections(IControlMsgHandler msgHandler, Context context,
                                                           JSONArray sectionsJson,
                                                           Set<String> pageIds,
                                                           Set<String> overlayIds,
                                                           boolean sortOrderFromEnvelope) throws WorkshopFormParserException {
            List<WorkshopSection> sections = new ArrayList<>();
            if (sectionsJson == null) {
                return sections;
            }
            Set<String> sectionIds = new HashSet<>();
            for (int i = 0; i < sectionsJson.size(); i++) {
                JSONObject itemJson = sectionsJson.getJSONObject(i);
                WorkshopSection section = parseEntity(msgHandler, context,
                        itemJson, "section[" + i + "]", WorkshopSection.class);
                if (sortOrderFromEnvelope) {
                    section.sortOrder = readEnvelopeSortOrder(itemJson,
                            "section[" + section.identityValue() + "]");
                }
                String parentId = StringUtils.trimToNull(itemJson.getString(KEY_PARENT_ID));
                String parentType = StringUtils.trimToNull(itemJson.getString(KEY_PARENT_TYPE));
                if (parentId == null || parentType == null) {
                    throw new IllegalStateException("section[" + section.identityValue() + "] envelope '"
                            + KEY_PARENT_ID + "' and '" + KEY_PARENT_TYPE + "' can not be empty");
                }
                SectionParentType type;
                try {
                    type = SectionParentType.parse(parentType);
                } catch (IllegalArgumentException e) {
                    throw new IllegalStateException("section[" + section.identityValue() + "] " + e.getMessage(), e);
                }
                switch (type) {
                    case PAGE -> {
                        if (!pageIds.contains(parentId)) {
                            throw new IllegalStateException("section[" + section.identityValue()
                                    + "] refers to unknown page: " + parentId);
                        }
                    }
                    case OVERLAY -> {
                        if (!overlayIds.contains(parentId)) {
                            throw new IllegalStateException("section[" + section.identityValue()
                                    + "] refers to unknown overlay: " + parentId);
                        }
                    }
                    case SECTION -> throw new IllegalStateException("section[" + section.identityValue()
                            + "] is a top-level section, parentType 'section' is not allowed in snapshot '"
                            + KEY_SECTIONS + "'; child sections belong to their parent's childSections");
                }
                section.parent = new WorkshopCptParentId(parentId, type);
                if (!sectionIds.add(section.identityValue())) {
                    throw new IllegalStateException("duplicate section id: " + section.identityValue());
                }
                sections.add(section);
            }
            return sections;
        }

        /**
         * 解析快照里的 widget 数组，并从信封字段回填 {@link WorkshopWidget#sectionId}。
         * <p>
         * 可挂载的 section 包括顶层 section 与它们的子分区（{@code childSections}）——
         * 子分区随父 section 落盘，但 widget 是按 {@code sectionId} 独立落盘的。
         */
        /**
         * 可挂载 section 的 id 集合 —— 顶层 section 与其子分区（子分区随父 section 落盘，
         * 但 widget 是按 {@code sectionId} 独立落盘的）。
         */
        private static Set<String> collectSectionIds(List<WorkshopSection> sections) {
            Set<String> sectionIds = new HashSet<>();
            for (WorkshopSection section : sections) {
                sectionIds.add(section.identityValue());
                if (section.childSections != null) {
                    for (SectionChild child : section.childSections) {
                        sectionIds.add(child.identityValue());
                    }
                }
            }
            return sectionIds;
        }

        private static List<WorkshopWidget> parseWidgets(IControlMsgHandler msgHandler, Context context,
                                                         JSONArray widgetsJson,
                                                         Set<String> sectionIds,
                                                         boolean sortOrderFromEnvelope) throws WorkshopFormParserException {
            List<WorkshopWidget> widgets = new ArrayList<>();
            if (widgetsJson == null) {
                return widgets;
            }
            Set<String> names = new HashSet<>();
            for (int i = 0; i < widgetsJson.size(); i++) {
                JSONObject itemJson = widgetsJson.getJSONObject(i);
                WorkshopWidget widget = parseEntity(msgHandler, context,
                        itemJson, "widget[" + i + "]", WorkshopWidget.class);
                if (sortOrderFromEnvelope) {
                    widget.sortOrder = readEnvelopeSortOrder(itemJson,
                            "widget[" + widget.identityValue() + "]");
                }
                String sectionId = StringUtils.trimToNull(itemJson.getString(KEY_SECTION_ID));
                if (sectionId == null) {
                    throw new IllegalStateException("widget[" + widget.identityValue() + "] envelope '"
                            + KEY_SECTION_ID + "' can not be empty");
                }
                if (!sectionIds.contains(sectionId)) {
                    throw new IllegalStateException("widget[" + widget.identityValue()
                            + "] refers to unknown section: " + sectionId);
                }
                widget.sectionId = sectionId;
                widget.display = parseWidgetDisplay(msgHandler, context, itemJson, widget);
                if (!names.add(widget.identityValue())) {
                    throw new IllegalStateException("duplicate widget id in module: " + widget.identityValue());
                }
                widgets.add(widget);
            }
            return widgets;
        }

        /**
         * 解析页头段的 widget —— 与 {@link #parseWidgets} 同形，差别只有归属：
         * 页头 widget 不属于任何 section，{@code sectionId} 一律覆写成
         * {@link WorkshopWidget#HEADER_SECTION_ID}，不采信前端传来的值。
         *
         * <p>前端可能压根不传 {@code sectionId}（页头 widget 在模型上没有 section 归属），
         * 因此这里<b>不</b>做「空则抛」的检查 —— 空与哨兵等价，都归一成哨兵。
         * 传了别的值则说明前后端契约错位，直接抛：静默覆写会把一个本该报错的缺陷
         * 变成「widget 存到了意想不到的位置」。
         */
        private static List<WorkshopWidget> parseHeaderWidgets(IControlMsgHandler msgHandler, Context context,
                                                               JSONArray widgetsJson) throws WorkshopFormParserException {
            List<WorkshopWidget> widgets = new ArrayList<>();
            if (widgetsJson == null) {
                return widgets;
            }
            Set<String> names = new HashSet<>();
            for (int i = 0; i < widgetsJson.size(); i++) {
                JSONObject itemJson = widgetsJson.getJSONObject(i);
                WorkshopWidget widget = parseEntity(msgHandler, context,
                        itemJson, "headerWidget[" + i + "]", WorkshopWidget.class);
                widget.sortOrder = readEnvelopeSortOrder(itemJson,
                        "headerWidget[" + widget.identityValue() + "]");
                String sectionId = StringUtils.trimToNull(itemJson.getString(KEY_SECTION_ID));
                if (sectionId != null && !WorkshopWidget.HEADER_SECTION_ID.equals(sectionId)) {
                    throw new IllegalStateException("headerWidget[" + widget.identityValue()
                            + "] must not belong to section: " + sectionId);
                }
                widget.sectionId = WorkshopWidget.HEADER_SECTION_ID;
                widget.display = parseWidgetDisplay(msgHandler, context, itemJson, widget);
                if (!names.add(widget.identityValue())) {
                    throw new IllegalStateException("duplicate header widget id: " + widget.identityValue());
                }
                widgets.add(widget);
            }
            return widgets;
        }

        /**
         * 解析 widget 信封里的显示配置；没带该键 ⇒ 返回 {@code null}（= 本次不改 Display）。
         *
         * <p>{@code impl} 由服务端算出（{@link AbstractWidgetDisplayConfig#configClazzOf}），
         * <b>不采信前端</b>：用完整还是精简是 widget 类型的固有属性，不是用户选项。
         * {@link WorkshopFormParser#parse} 只从 {@code itemJson.impl} 反查 descriptor
         * （缺 impl 直接抛，找得到的 descriptor 字段集合还可能不是目标那份），
         * 因此这里先覆写 impl 再交给它解析 —— 拿到的一定是目标类，字段校验也按目标类做。
         *
         * <p>{@code widgetId} 同理由服务端写死：它是显示配置的 identity（也是落盘文件名），
         * 语义上等于「这份配置属于哪个 Widget」。前端表单里它以 {@code readonly} 展示，
         * 但请求体是客户端可控的 —— 采信它等于允许把配置写到别的 Widget 名下。这里先覆写
         * 再校验（该字段 {@code validate = require}，缺了会校验失败，不能指望前端一定带）。
         *
         * <p>覆写发生在 {@code clone()} 出来的副本上：{@code itemJson} 属于请求体，
         * 后面解析 widget 自身时还要用原始的那份。
         */
        private static AbstractWidgetDisplayConfig parseWidgetDisplay(IControlMsgHandler msgHandler,
                                                                      Context context, JSONObject itemJson,
                                                                      WorkshopWidget widget) throws WorkshopFormParserException {
            JSONObject displayJson = itemJson.getJSONObject(KEY_DISPLAY_CONFIG);
            if (displayJson == null) {
                return null;
            }
            JSONObject forced = (JSONObject) displayJson.clone();
            forced.put(AttrValMap.PLUGIN_EXTENSION_IMPL,
                    AbstractWidgetDisplayConfig.configClazzOf(widget).getName());
            JSONObject vals = forced.getJSONObject(AttrValMap.PLUGIN_EXTENSION_VALS);
            if (vals == null) {
                vals = new JSONObject();
                forced.put(AttrValMap.PLUGIN_EXTENSION_VALS, vals);
            }
            JSONObject widgetIdVal = new JSONObject();
            widgetIdVal.put(Descriptor.KEY_primaryVal, widget.identityValue());
            vals.put(KEY_WIDGET_ID, widgetIdVal);

            AbstractWidgetDisplayConfig display = parseEntity(msgHandler, context, forced,
                    "widget[" + widget.identityValue() + "]." + KEY_DISPLAY_CONFIG,
                    AbstractWidgetDisplayConfig.class);
            if (display != null) {
                // 校验通过后仍以服务端值为准（上面的覆写已经生效，这里只是把契约写明）
                display.widgetId = widget.identityValue();
            }
            return display;
        }

        /**
         * 用 POST 形态的 item JSON 构造实体实例。
         *
         * <p>解析、校验与实例化统一交给 {@link WorkshopFormParser}：必填、{@code Validator}、
         * 嵌套子表单（如 section 的 {@code childSections}）都由框架完成。
         * 改造前这里是 {@code createDescribable(...).getInstance()} —— 只解析不校验，
         * 非法枚举、缺字段会一路带进落盘流程。
         */
        private static <T> T parseEntity(IControlMsgHandler msgHandler, Context context,
                                         JSONObject itemJson, String label, Class<T> expectedType) throws WorkshopFormParserException {
            return WorkshopFormParser.parse(msgHandler, context, itemJson, label, expectedType);
        }

        /**
         * 解析页面数组。
         *
         * <p>线与 section / overlay / widget 完全一致：{@code {impl, vals}} 的 POST 表单项，
         * 由 {@link WorkshopFormParser} 校验并实例化。{@code template} 是
         * {@link PageTemplate} 聚合属性插件，线上形态是嵌套的 {@code {impl, vals}}，
         * 由框架按 Describable 规则反序列化。
         *
         * <p>信封 {@code sortOrder} 不是表单字段语义（快照路径由数组顺序表达、delta 路径由客户端
         * 实体给出），因此实例化后再覆盖。
         *
         * @param normalizeByIndex {@code true} = 整对象快照路径，序号取数组下标；
         *                         {@code false} = delta 路径，序号取信封字段（必填）
         */
        private static List<WorkshopPage> parsePages(IControlMsgHandler msgHandler, Context context,
                                                     JSONArray pagesJson, boolean normalizeByIndex)
                throws WorkshopFormParserException {
            if (pagesJson == null) {
                throw new IllegalStateException("snapshot '" + KEY_PAGES + "' must be an array");
            }
            List<WorkshopPage> pages = new ArrayList<>(pagesJson.size());
            Set<String> ids = new HashSet<>();
            for (int i = 0; i < pagesJson.size(); i++) {
                JSONObject pageJson = pagesJson.getJSONObject(i);
                WorkshopPage page = parseEntity(msgHandler, context,
                        pageJson, "page[" + i + "]", WorkshopPage.class);
                // 框架校验保证 id 非空；唯一性不是单实例校验能覆盖的，仍在这里检查
                if (!ids.add(page.identityValue())) {
                    throw new IllegalStateException("duplicate page id: " + page.identityValue());
                }
                page.sortOrder = normalizeByIndex
                        // 整对象快照路径：序号由数组顺序表达
                        ? i
                        // delta 路径：序号是客户端实体上的权威值，服务端不再归一化
                        : readEnvelopeSortOrder(pageJson, "page[" + page.identityValue() + "]");
                pages.add(page);
            }
            // 本批内部先查一次：快照路径到此为止（全量）；
            // delta 路径还要在 doApplyModule 里并上磁盘存量后再查（见该方法）。
            assertUniqueRouteIds(pages);
            return pages;
        }

        /**
         * {@code routeId} 在模块内必须唯一 —— 它是 URL 里的页面段，重号会让同一个链接
         * 指向两页，且前端按首个匹配渲染，另一页永远打不开。
         *
         * <p>空值不参与（{@code routeId} 是可选字段）。框架的 {@code Validator} 只做单实例校验，
         * 管不到跨实例冲突，因此两条保存路径都要各自调用本方法：
         * <ul>
         *   <li>快照路径（{@code module-save}）：数组即全量，{@link #parsePages} 里一次查完；</li>
         *   <li>增量路径（{@code module-apply}）：数组只有 upserts，必须先并上磁盘存量再查。</li>
         * </ul>
         */
        private static void assertUniqueRouteIds(Collection<WorkshopPage> pages) {
            Map<String, String> routeIdByPageId = new LinkedHashMap<>();
            for (WorkshopPage page : pages) {
                routeIdByPageId.put(page.identityValue(), StringUtils.trimToNull(page.routeId));
            }
            assertNoDuplicateRouteIds(routeIdByPageId);
        }

        /**
         * 增量路径的 routeId 唯一性校验：并上「磁盘存量 − 本轮删除 + 本轮 upsert」再查。
         *
         * <p>为什么不能只看 {@code pageUpserts}：{@code module-apply} 只提交变过的页面，
         * 未变的页面根本不在数组里 —— 只查 upserts 会让「把第 2 页改成和第 1 页同一个
         * routeId」静默通过，之后同一个 URL 段指向两页，前端按首个匹配渲染，另一页永远打不开。
         */
        private static void assertUniqueRouteIdsAfterApply(String ontologyDomainId, String moduleName,
                                                           List<WorkshopPage> pageUpserts,
                                                           Set<String> pageDeletes) {
            Map<String, String> routeIdByPageId = new LinkedHashMap<>();
            for (WorkshopPage existing : WorkshopPageStore.create(ontologyDomainId, moduleName).listAll()) {
                if (pageDeletes.contains(existing.identityValue())) {
                    continue;
                }
                routeIdByPageId.put(existing.identityValue(), StringUtils.trimToNull(existing.routeId));
            }
            // 按 pageId 覆盖：同页改掉 / 清空 routeId 时旧值随之消失，不会误判成重号
            for (WorkshopPage upsert : pageUpserts) {
                routeIdByPageId.put(upsert.identityValue(), StringUtils.trimToNull(upsert.routeId));
            }
            assertNoDuplicateRouteIds(routeIdByPageId);
        }

        /**
         * @param routeIdByPageId pageId → routeId（可为 null，表示该页没有 URL 标识）
         */
        private static void assertNoDuplicateRouteIds(Map<String, String> routeIdByPageId) {
            Set<String> seen = new HashSet<>();
            for (String routeId : routeIdByPageId.values()) {
                if (routeId == null) {
                    continue;
                }
                if (!seen.add(routeId)) {
                    throw new IllegalStateException("duplicate page routeId '" + routeId
                            + "' —— 页面 URL 标识在模块内必须唯一");
                }
            }
        }

        // ==================================================================
        //  WorkshopHeader（模块页头）
        //
        //  与 module 是 1:1，由 WorkshopHeaderStore 独立落盘
        //  （ontology/{domain}/workshop/{moduleName}/header/{moduleName}.xml）。
        //  前端配置入口在 Workshop 编辑器的 Layout 面板。
        // ==================================================================

        /**
         * header-get: 查询模块的页头配置（尚未配置过返回默认值，visible = true）
         */
        private void doHeaderGet(IControlMsgHandler msgHandler,
                                 IPluginContext pluginContext,
                                 Context context) throws Exception {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
            }

            WorkshopHeader header = createModuleService().getHeader(ontologyDomainId, moduleName);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("header", headerToJSON(header, moduleName));
            pluginContext.setBizResult(context, result);
        }

        /**
         * header-update: 覆盖式更新页头配置。
         *
         * <p>提交的是<b>整份</b> header 实例（{@code {impl, vals}} 形态），而不是字段 patch。
         * 这不是偏好问题：{@code orientation}（载荷里含折叠配置）等是聚合属性字段，
         * 切换方向意味着换一个<b>子类</b>（丢掉 {@code HorizontalOrientation.height}、
         * 带上 {@code VerticalOrientation.width}），逐字段 patch 表达不了「换子类」这件事。
         *
         * <p>解析、校验与实例化统一交给 {@link WorkshopFormParser}（{@code AttrValMap} +
         * {@code validateWithScope(STRICT)} + {@code newInstance()}），与页面 / 分区 / widget
         * 保存链路同一套写法。改造前这里是手写的 11 个字段映射 + {@code String(v)} 参数拼接，
         * 那套方式天生承载不了嵌套结构。
         *
         * <p>{@code id} 以 URL 参数为准，避免表单里的值被改动后写到别的模块文件上。
         *
         * <p>header item 作为 <b>JSON body</b> 提交（路由参数仍在 query string）——
         * {@code AttrValMap.parseDescribableMap} 需要的是反序列化后的对象，而 body 由
         * {@code getJSONPostContent()} 统一解析。
         */
        private void doHeaderUpdate(IControlMsgHandler msgHandler,
                                    IPluginContext pluginContext,
                                    Context context) throws Exception {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");

            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
                throw new IllegalStateException("param 'ontologyDomainId' and 'name' can not be empty");
            }

            JSONObject headerJson = pluginContext.getJSONPostContent();
            if (headerJson == null) {
                throw new IllegalStateException("json body (header item) can not be empty");
            }
            WorkshopHeader header = WorkshopFormParser.parse(msgHandler, context,
                    headerJson, "header", WorkshopHeader.class);
            // id 是落盘文件名，以 URL 参数为准
            header.id = moduleName;

            WorkshopModuleService svc = createModuleService();
            WorkshopHeader saved = svc.saveHeader(pluginContext, Optional.of(context),
                    ontologyDomainId, moduleName, header);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("header", headerToJSON(saved, moduleName));
            pluginContext.setBizResult(context, result);
        }

        private static JSONObject headerToJSON(WorkshopHeader header, String moduleName) throws Exception {
            JSONObject json = WorkshopHeader.toJSON(header);
            json.put("moduleId", moduleName);
            return json;
        }

        private static JSONObject pageToJSON(WorkshopPage page) {
            JSONObject pj = new JSONObject();
            // id 是页面主键（UUID，identity）也是引用/寻址键；name 是可编辑的显示名
            pj.put("id", page.identityValue());
            pj.put("name", page.name);
            pj.put("displayName", page.displayName);
            // template 现在是 Describable 插件对象，必须走标准 GET 序列化（{impl, vals}）——
            // 手写字段列表会把它整个丢掉，前端拿不到 impl 就只能回落成默认布局，
            // 表现为「选的模板永远不生效」且不报任何错。
            pj.put("template", templateToJSON(page.template));
            pj.put("sortOrder", page.sortOrder != null ? page.sortOrder : 0);
            // routeId 是 URL 寻址键（可选）。GET 响应是手写 JSON、不走 DescribableJSON，
            // 漏写不会报错，只会让前端永远拿不到 —— 表现为「填了 URL 标识但链接仍是 UUID」。
            pj.put("routeId", page.routeId);
            return pj;
        }

        private static JSONObject templateToJSON(PageTemplate template) {
            if (template == null) {
                return null;
            }
            try {
                return new DescribableJSON<>(template).getItemJson();
            } catch (Exception e) {
                throw new RuntimeException("fail to serialize page template:"
                        + template.getClass().getName(), e);
            }
        }

        // ==================================================================
        //  变量端点（自 WorkshopVariableOperation.DefaultDescriptor 迁入，type 加 variable_ 前缀）
        // ==================================================================

        /**
         * 查询单个变量（type = variable_get）。
         *
         * <p>变量族的模块名参数键沿用 {@link WorkshopVariable#PARAM_MODULE_NAME}
         * （键 {@code workshop}），与模块族操作读 {@code name} 不同。
         */
        private void doVariableGet(IControlMsgHandler msgHandler,
                                   IPluginContext pluginContext,
                                   Context context) throws Exception {
            String ontologyDomainId = requireParam(msgHandler, WorkshopVariable.PARAM_ONTOLOGY_DOMAIN_ID);
            String moduleName = requireParam(msgHandler, WorkshopVariable.PARAM_MODULE_NAME);
            String variableName = requireParam(msgHandler, WorkshopVariable.PARAM_VARIABLE_NAME);

            WorkshopVariable variable = createModuleService().getVariable(ontologyDomainId, moduleName, variableName);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            // service 层 getVariable 目前是无持久化的空壳（恒返回 null），不能让
            // toVariableJSON(null) 抛 NPE——与前端 res.bizresult?.variable 的空值分支对齐
            result.put("variable", variable == null ? null : WorkshopVariable.toVariableJSON(variable));
            pluginContext.setBizResult(context, result);
        }

        /**
         * 列出模块下的全部变量（type = variable_list）。
         *
         * <p>本端点现在<b>只服务「变量保存 / 删除之后的刷新」</b>：模块初始化时的变量列表
         * 由模块 GET 一起下发（{@link #doGet}），面板不再单独请求一次。
         * 两条链路共用 {@link WorkshopVariable#toVariableJSON}，故这里的逐项形态与模块
         * payload 里的 {@code variables} 必须保持一致（含信封字段 {@code moduleId}）。
         */
        private void doVariableList(IControlMsgHandler msgHandler,
                                    IPluginContext pluginContext,
                                    Context context) throws Exception {
            String ontologyDomainId = requireParam(msgHandler, WorkshopVariable.PARAM_ONTOLOGY_DOMAIN_ID);
            String moduleName = requireParam(msgHandler, WorkshopVariable.PARAM_MODULE_NAME);

            WorkshopModuleService svc = createModuleService();
            List<WorkshopVariable> variables = svc.listVariables(ontologyDomainId, moduleName);

            JSONArray variablesJson = new JSONArray();
            if (!variables.isEmpty()) {
                WorkshopModule module = svc.getModule(ontologyDomainId, moduleName);
                // 与模块 GET 一致：信封里带的是模块的 UUID 主键，不是 moduleName。
                // 只在确有变量时才加载模块 —— 空列表没有任何条目需要这个信封字段。
                String moduleId = module == null ? null : module.getId();
                for (WorkshopVariable variable : variables) {
                    JSONObject vj = WorkshopVariable.toVariableJSON(variable);
                    vj.put("moduleId", moduleId);
                    variablesJson.add(vj);
                }
            }

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("variables", variablesJson);
            pluginContext.setBizResult(context, result);
        }

        /**
         * 删除变量（type = variable_delete）。
         *
         * <p>落盘委托 {@link WorkshopModuleService#deleteVariable}：删除前先做存在性校验与
         * 引用校验（被页面 / 浮层 / 页头组件 / 其他变量的配置引用时抛
         * {@code IllegalStateException}，消息里列出全部引用位置，前端删除确认处展示）。
         */
        // ==================================================================
        //  workshop_ai_generate（step-20）：Workshop AI 生成端点（SSE 进度推送）
        // ==================================================================

        /**
         * Workshop AI 生成：选型 → 逐实例生成 → 落盘（{@code WorkshopAIGenerator.generate}），
         * 进度经 SSE 推送（{@link BasicInfterExecuteDesc} 同款 {@code getEventStreamWriter} 模式）。
         *
         * <p><b>SSE 事件契约（前端对齐用，本 javadoc 即契约）</b>：
         * <table>
         *   <tr><th>事件（{@link SSERunnable.SSEEventType}）</th><th>data（JSON）</th><th>时机</th></tr>
         *   <tr><td>{@code AI_AGNET_PROGRESS}</td>
         *       <td>{@code {phase, percent, message}}（phase ∈ selection/generate/persist）</td>
         *       <td>选型逐轮 / 逐实例 / 落盘逐段节点</td></tr>
         *   <tr><td>{@code AI_AGNET_LLM_CHAT_STATUS}</td>
         *       <td>{@code {round, toolName, impl}}</td>
         *       <td>选型 tool 循环每轮（模型在获取组件 schema）</td></tr>
         *   <tr><td>{@code AI_AGNET_DONE}</td>
         *       <td>{@link GenerationResult} JSON</td>
         *       <td>成功结束（createdVariables/createdWidgets/createdActions/createdPages/
         *       reusedObjectTypes/summary）</td></tr>
         *   <tr><td>{@code AI_AGNET_ERROR}</td><td>{@code {message}}</td>
         *       <td>任何失败（消息可读、不泄漏堆栈；含补偿回滚结果）</td></tr>
         * </table>
         *
         * <p>使用方式（前端 URL）：
         * <pre>
         * POST /coredefine/corenodemanage.ajax
         *   ?event_submit_do_description_process=y
         *   &amp;action=plugin_action
         *   &amp;impl=com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule
         *   &amp;type=workshop_ai_generate
         *   &amp;ontologyDomainId={domainId}
         *   &amp;name={moduleName}
         *   &amp;requirementDesc={需求描述}
         *   [&amp;llmProvider={providerIdentity}]（缺省取第一个 isAvailable() 的实例）
         * </pre>
         *
         * <p>执行模型与 {@code BasicInfterExecuteDesc} 一致：请求线程内同步执行 +
         * CountDownLatch 等待（无任务队列），等待上限 {@value #AI_GENERATE_MAX_WAIT_MINUTES} 分钟
         * （多轮 LLM 生成是长任务，超时按 ERROR 事件收敛，不让请求线程无限挂起）。
         */
        private void doWorkshopAIGenerate(IControlMsgHandler msgHandler,
                                          IPluginContext pluginContext,
                                          Context context) throws Exception {
            String ontologyDomainId = msgHandler.getString("ontologyDomainId");
            String moduleName = msgHandler.getString("name");
            String requirementDesc = msgHandler.getString("requirementDesc");
            String llmProviderIdentity = msgHandler.getString("llmProvider");

            // 1. 参数校验（长度上限防滥用；requirementDesc 是 prompt 原料）
            if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)
                    || StringUtils.isEmpty(requirementDesc)) {
                pluginContext.addErrorMessage(context,
                        "参数 ontologyDomainId / name / requirementDesc 均不能为空");
                return;
            }
            if (requirementDesc.length() > AI_GENERATE_REQUIREMENT_MAX_LEN) {
                pluginContext.addErrorMessage(context, "requirementDesc 长度不能超过 "
                        + AI_GENERATE_REQUIREMENT_MAX_LEN + " 字符");
                return;
            }

            // 2. LLM Provider 选取：请求参数 llmProvider → load；缺省 → loadAll 后取第一个
            //    isAvailable() 的；无可用 → 明确错误
            final LLMProvider provider;
            if (WorkshopAIGenerator.TEST_GENERATOR_HOOK.get() != null) {
                // 测试钩子场景：打桩 generator 自带 provider mock，跳过真实选取
                provider = null;
            } else if (StringUtils.isNotEmpty(llmProviderIdentity)) {
                provider = LLMProvider.load(pluginContext, llmProviderIdentity);
            } else {
                provider = LLMProvider.loadAll(pluginContext.getLoginUser()).stream()
                        .filter(LLMProvider::isAvailable)
                        .findFirst()
                        .orElse(null);
                if (provider == null) {
                    pluginContext.addErrorMessage(context,
                            "当前无可用的 LLM Provider 实例，请先在系统设置中配置并启用一个 LLM Provider");
                    return;
                }
            }

            // 3. SSE 通道（BasicInfterExecuteDesc 同款）
            SSEEventWriter sseWriter = msgHandler.getEventStreamWriter();
            java.util.concurrent.CountDownLatch doneSignal = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.atomic.AtomicReference<GenerationException> failure //
                    = new java.util.concurrent.atomic.AtomicReference<>();

            WorkshopAIGenerator generator = WorkshopAIGenerator.newAIWorkshopGenerator(provider);
            GenerateRequest request = new GenerateRequest(ontologyDomainId, moduleName,
                    requirementDesc, llmProviderIdentity);

            // 4. 请求线程内同步执行（无任务队列），ProgressCallback → SSE 事件透传。
            //    ⚠️ 请求线程的 IPluginContext ThreadLocal 不会跟随 supplyAsync 的新线程，
            //    先捕获再在新线程铺底（落盘链 / SELECTABLE 取数硬依赖线程上下文）
            final IPluginContext capturedContext = IPluginContext.getThreadLocalInstance();
            java.util.concurrent.CompletableFuture<GenerationResult> future //
                    = java.util.concurrent.CompletableFuture.supplyAsync(() -> {
                IPluginContext.setPluginContext(capturedContext);
                try {
                    return generator.generate(request, (percent, message) -> {
                        try {
                            sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_PROGRESS,
                                    JsonUtil.toString(new JSONObject(Map.of(
                                            "phase", aiPhaseOf(message), "percent", percent,
                                            "message", message)), false));
                        } catch (Exception e) {
                            logger.warn("write SSE progress failed: {}", e.getMessage());
                        }
                    });
                } finally {
                    IPluginContext.setPluginContext(null);
                }
            });

            future.whenComplete((result, error) -> {
                try {
                    if (error != null) {
                        Throwable cause = (error instanceof GenerationException ge)
                                ? ge : (error.getCause() instanceof GenerationException ge2
                                ? ge2 : error);
                        String message = (cause instanceof GenerationException generationException)
                                ? generationException.getMessage()
                                : "生成失败: " + cause.getMessage();
                        failure.set(new GenerationException(message,
                                cause instanceof GenerationException ? cause : null));
                        sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_ERROR,
                                JsonUtil.toString(new JSONObject(Map.of("message", message)), false));
                    } else {
                        sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_DONE,
                                JsonUtil.toString(result, false));
                    }
                } catch (Exception e) {
                    logger.warn("write SSE terminal event failed: {}", e.getMessage());
                } finally {
                    doneSignal.countDown();
                }
            });

            if (!doneSignal.await(AI_GENERATE_MAX_WAIT_MINUTES, java.util.concurrent.TimeUnit.MINUTES)) {
                future.cancel(true);
                sseWriter.writeSSEEvent(SSERunnable.SSEEventType.AI_AGNET_ERROR,
                        JsonUtil.toString(new JSONObject(Map.of("message",
                                "生成超时（等待上限 " + AI_GENERATE_MAX_WAIT_MINUTES + " 分钟）")), false));
            }
        }

        /**
         * 进度消息 → SSE phase 标签（供前端分区渲染）
         */
        private static String aiPhaseOf(String message) {
            if (message.contains("选型")) {
                return "selection";
            }
            if (message.contains("已落盘") || message.contains("已生成页面")) {
                return "persist";
            }
            return "generate";
        }

        /**
         * 仅供同包测试注入打桩 generator（null = 恢复真实装配）
         */
        static void setTestGeneratorHook(WorkshopAIGenerator generator) {
            WorkshopAIGenerator.TEST_GENERATOR_HOOK.set(generator);
        }

        private void doVariableDelete(IControlMsgHandler msgHandler,
                                      IPluginContext pluginContext,
                                      Context context) throws Exception {
            String ontologyDomainId = requireParam(msgHandler, WorkshopVariable.PARAM_ONTOLOGY_DOMAIN_ID);
            String moduleName = requireParam(msgHandler, WorkshopVariable.PARAM_MODULE_NAME);
            String variableName = requireParam(msgHandler, WorkshopVariable.PARAM_VARIABLE_NAME);

            createModuleService().deleteVariable(pluginContext, Optional.of(context),
                    ontologyDomainId, moduleName, variableName);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("message", "Workshop Variable 已删除");
            pluginContext.setBizResult(context, result);
        }

        /**
         * {@code variable_compute} 请求里上游变量值快照（{@code {变量名: 值}} 的 JSON 串）
         * 的参数键。与前端 {@code WorkshopVariableApiService#computeValue} 对齐：该键<b>可选</b>，
         * 无上游依赖的变量（如标量聚合）允许缺省或传空对象。
         */
        static final String PARAM_COMPUTE_CONTEXT = "context";

        /**
         * 计算变量值（type = variable_compute）。
         *
         * <p>计算内核在 {@link VariableComputationService}：只服务
         * {@code isBackendComputed() == true} 的三种定义方式（function /
         * object-set-aggregation / sql-query），依赖变量的计算与循环依赖判定留在前端——
         * 请求方把上游依赖当前值折叠成 {@code context}（{@link #PARAM_COMPUTE_CONTEXT}）
         * 随请求上送，本端点只读 context、不递归计算。
         *
         * <p>使用方式（前端 URL）：
         * <pre>
         * POST /coredefine/corenodemanage.ajax
         *   ?event_submit_do_description_process=y
         *   &amp;action=plugin_action
         *   &amp;impl=com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule
         *   &amp;type=variable_compute
         *   &amp;ontologyDomainId={domainId}
         *   &amp;workshop={moduleName}
         *   &amp;variableName={variableName}
         *   [&amp;context={变量名: 值, ...}]
         * </pre>
         *
         * <p>响应：{@code bizresult.value} = 计算结果（JSON 安全标量，聚合空集时为 null）。
         * 定义方式不受支持 / 变量不存在 / 脚本执行失败时按异常收敛（success=false +
         * errormsg，前端 {@code VariableService.computeBackend} 的调用方在 promise error
         * 侧拿到）。
         */
        private void doVariableCompute(IControlMsgHandler msgHandler,
                                       IPluginContext pluginContext,
                                       Context context) throws Exception {
            String ontologyDomainId = requireParam(msgHandler, WorkshopVariable.PARAM_ONTOLOGY_DOMAIN_ID);
            String moduleName = requireParam(msgHandler, WorkshopVariable.PARAM_MODULE_NAME);
            String variableName = requireParam(msgHandler, WorkshopVariable.PARAM_VARIABLE_NAME);
            JSONObject computeContext = parseComputeContext(msgHandler.getString(PARAM_COMPUTE_CONTEXT));

            Object value = new VariableComputationService()
                    .computeValue(ontologyDomainId, moduleName, variableName, computeContext);

            JSONObject result = new JSONObject();
            result.put(IAjaxResult.KEY_SUCCESS, true);
            result.put("value", value);
            pluginContext.setBizResult(context, result);
        }

        /**
         * 解析 {@code context} 参数（{@code {变量名: 值}} 的 JSON 串）。缺省 / 空串等价空对象；
         * 非法 JSON 是调用方契约错误，给出带原文的报错而不是静默当成空映射——那会让
         * 函数形参全部落 null，错误被推迟到脚本内部才暴露。
         */
        private static JSONObject parseComputeContext(String raw) {
            if (StringUtils.isEmpty(raw)) {
                return new JSONObject();
            }
            try {
                return JSON.parseObject(raw);
            } catch (Exception e) {
                throw new IllegalStateException("param '" + PARAM_COMPUTE_CONTEXT
                        + "' is not legal JSON: " + raw, e);
            }
        }

        private static String requireParam(IControlMsgHandler msgHandler, String paramName) {
            String val = msgHandler.getString(paramName);
            if (StringUtils.isEmpty(val)) {
                throw new IllegalStateException("param '" + paramName + "' can not be empty");
            }
            return val;
        }

        // ==================================================================
        //  JSON 序列化辅助
        // ==================================================================

        private static JSONObject toResultJSON(WorkshopModule module) {
            JSONObject json = new JSONObject();
            json.put("id", module.getId());
            json.put("name", module.name);
            json.put("description", module.description);
            // json.put("ontologyDomainId", module.ontologyDomainId);
            json.put("stateSavingEnabled", module.stateSavingEnabled);
            json.put("createdBy", module.getCreatedBy());
            json.put("createdAt", module.getCreatedAt() != null ? module.getCreatedAt().toString() : null);
            json.put("updatedBy", module.getUpdatedBy());
            json.put("updatedAt", module.getUpdatedAt() != null ? module.getUpdatedAt().toString() : null);

            if (module.pages != null) {
                json.put("pagesCount", module.pages.size());
            }
            if (module.variables != null) {
                json.put("variablesCount", module.variables.size());
            }
            if (module.overlays != null) {
                json.put("overlaysCount", module.overlays.size());
            }
            return json;
        }
    }
}
