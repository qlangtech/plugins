package com.qlangtech.tis.plugin.ontology.workshop.model;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.impl.XmlFile;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule;
import com.qlangtech.tis.plugin.ontology.workshop.enums.RecomputeBehavior;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.enums.WorkshopCptType;
import com.qlangtech.tis.plugin.ontology.workshop.enums.WorkshopCptTypeGetter;
import com.qlangtech.tis.plugin.ontology.workshop.model.config.MappingInterfaceConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.config.NoneInterfaceConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.config.VariableInterfaceConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.config.VariableRoutingConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.config.VariableStateSavingConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.VariableDefinitionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.service.WorkshopModuleService;
import com.qlangtech.tis.plugin.ontology.workshop.store.BasicWorkshopStoreGetter;
import com.qlangtech.tis.util.DescribableJSON;
import com.qlangtech.tis.util.HeteroEnum;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.Selectable;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.qlangtech.tis.extension.Descriptor.getPluginFileName;
import static com.qlangtech.tis.plugin.ontology.Ontology.ONTOLOGY;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyValueType.KEY_START_PERSISTENCE;

/**
 * Workshop Variable 实体 —— Workshop 的模块级变量定义，也是整个 Workshop 的数据流引擎。
 *
 * <p>页面、浮层、组件之间不直接通信，全部通过读/写变量传递数据。设计公式：
 * <pre>
 *   Variable = Type + Definition + Value + Dependencies
 * </pre>
 * 设计文档：/opt/misc/palantir-study/use-case-data-quality/detail-design/workshop/03-variable-system.md
 *
 * <p>实体层次上，它与 pages / overlays / header 并列，是 {@code WorkshopModule} 聚合根下的子实体之一。
 *
 * <h3>类型由子类承担，因此是单步插件</h3>
 * 变量类型（{@link VariableType}）与定义方式（{@link #definitionConfig}）并非彼此独立：
 * 只有一部分定义方式能产出某一类值（「对象集合定义」只能产出 {@code OBJECT_SET}，
 * 「函数计算」能产出绝大多数类型），两者是 12×8 的多对多关系，映射表见
 * {@link VariableDefinitionConfig#TYPE_DEFINITIONS}。挤在一张表单里时，用户会同时看到两个
 * 互不相关的控件，能选出「数值类型的对象集合定义」这类自相矛盾的状态。
 *
 * <p>本类此前是 {@code MultiStepsSupportHost}（第一步选类型、第二步选定义方式），靠第二步
 * 读取第一步实例的<em>运行时上下文</em>来收敛候选集。现在改为：<b>每个 {@link VariableType}
 * 常量对应一个本类的具体子类</b>（见 {@code ...workshop.model.variable} 包），类型成了
 * <em>编译期的静态事实</em>，收敛条件因此可以写死在子类的 descriptor 里
 * （见 {@link BasicDescriptor}），两步的全部动机随之消失 —— 与
 * {@link VariableDefinitionConfig} 删掉平行的 {@code definitionType} 字段是同一条原则：
 * 枚举<em>作为实例字段</em>是重复的分类体系，枚举<em>作为静态类型表</em>不是。
 *
 * <p>子类可以增补自己的 {@code @FormField}（自有字段的 ordinal 从 <b>100</b> 起，
 * 避免与基类的 -1..6 撞号导致排序不确定）；只有声明了字段的子类才需要自己的 {@code .json}。
 *
 * <h3>落盘校验</h3>
 * 表单侧的下拉过滤只是体验，权威的落盘守卫是 {@link #validateDefinition(WorkshopVariable)} ——
 * 绕过前端直接 POST 非法组合一样会被拒绝。
 *
 * <h3>消费方</h3>
 * <ol>
 *   <li><b>配置期</b>：{@code WidgetOptionHelper} 把变量名列表作为 widget 表单的 SELECTABLE 选项
 *       （objectSetVar / textVariable），并据选中的变量反查其引用的 Ontology 对象类型属性列表，
 *       供 labelProp / startProp / endProp 等级联字段使用 —— 变量在此充当
 *       「widget 配置 → Ontology 元数据」的桥梁。为此本类提供了
 *       {@link #getName()} / {@link #getVariableType()} / {@link #getDefinitionConfig()} 便捷访问器</li>
 *   <li><b>运行期</b>：前端 VariableService 构建依赖 DAG、拓扑排序、变更传播自动重算</li>
 *   <li><b>运行期</b>：{@code VariableBasedVisibility}（Overlay 用，支持比较表达式）与
 *       {@code ConditionalVisibility}（Section / Widget 用，仅判真假）引用变量做条件可见性</li>
 *   <li><b>运行期</b>：{@code interfaceConfig} / {@code routingConfig} / {@code stateSavingConfig}
 *       三个 config 字段表单已隐藏（json {@code disable: true}）、运行期尚未接入，
 *       类与落盘保留待后续期实现</li>
 * </ol>
 *
 * <h3>持久化</h3>
 * {@code WorkshopModule.variables} 是 {@code transient} 字段，XStream 序列化插件配置时会跳过它，
 * 所以变量不随模块 XML 落盘，而是每个变量一个独立文件：
 * <pre>{@code ontology/{domain}/workshop/{moduleName}/{name}.xml}</pre>
 * 目录由 {@code WorkshopModule.getWorkshopDir} 决定，文件名即 {@link #name}
 * （经 {@link #normalizeName} 归一化）。链路是
 * {@code WorkshopVariable.workshopVariable}（HeteroEnum）→ {@code BasicWorkshopStoreGetter}
 * → {@code KeyedPluginStore}，其中 {@code identityValue()} 就是文件名。
 * <p>
 * 注意 {@code ...workshop.store.WorkshopVariableStore} 整文件已被注释，不是活链路；
 * 活链路是上面的 HeteroEnum。
 * <p>
 * 文件里记录的是<b>具体子类</b>的类名，因此重命名或移动子类会让旧文件被静默跳过。
 *
 * <h3>变量自己的 HTTP 路由</h3>
 * CRUD 收编在 {@code WorkshopModule.DefaultDescriptor.httpProcess}（本工程
 * {@code ...workshop.WorkshopModule}），type 加 {@code variable_} 前缀
 * （variable_get / variable_list / variable_delete），模块名参数键是
 * {@link #PARAM_MODULE_NAME}（键 {@code workshop}）。
 *
 * @see com.qlangtech.tis.plugin.ontology.workshop.model.variable.StringVariable
 * @see BasicDescriptor
 */
public abstract class WorkshopVariable implements Describable<WorkshopVariable>, Serializable, IdentityName,
        IPluginStore.ManipuldateProcessor, IPluginStore.AfterPluginSaved {
    private static final Logger logger = LoggerFactory.getLogger(WorkshopVariable.class);
    public static final String VARIABLE_DIR_NAME = "variables";
    private static final WorkshopVariableStoreGetter storeGetter = new WorkshopVariableStoreGetter();

    /**
     * {@code lazyLoading} 已废弃（2026-11）：前端变量一律按需计算，字段已从本类删除。
     * 存量变量 XML 中可能残留 {@code <lazyLoading>} 节点，XStream 反序列化对配置节点是
     * 严格口径，这里向共享实例注册 omitField 兜底 —— 同时抑制反序列化报错与序列化回写。
     *
     * <p>omitField 按「字段声明类」注册，本类是 12 个变量类型子类的基类，因此对全部子类
     * 的实例同样生效（由 {@code TestWorkshopVariableLegacyXmlCompat} 锚点实证）。
     * 变量落盘走 {@code KeyedPluginStore} → {@code XmlFile.DEFAULT_XSTREAM} 共享实例，
     * 注册到这里即覆盖全部读写路径。
     */
    static {
        XmlFile.DEFAULT_XSTREAM.omitField(WorkshopVariable.class, "lazyLoading");
    }

    public static List<WorkshopVariable> loadAll(String ontologyDomainId, String workshop) {

        return storeGetter.loadAll(ontologyDomainId, Optional.of(workshop));
    }

    public static <T extends WorkshopVariable> T loadDetail(String variableName) {

        IPluginContext pluginContext = IPluginContext.getThreadLocalInstance();
//        if (pluginContext == null) {
//            throw new IllegalStateException();
//        }
        // try {

        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(pluginContext.getContext());
        String domain = meta.getDomain();
        String workshop = meta.getDelegate().getExtraParam(KEY_WORKSHOP);
        if (StringUtils.isEmpty(domain) || StringUtils.isEmpty(workshop)) {
            throw new IllegalStateException("param domain or moduleName can not be null");
        }

        return (T) storeGetter.load(domain, Optional.of(workshop), variableName);
    }


    @TISExtension
    public static final HeteroEnum<WorkshopVariable> workshopVariable //
            = new HeteroEnum<WorkshopVariable>(//
            WorkshopVariable.class, //
            Ontology.KEY_ONTOLOGY_WORKSHOP_VARIABLE, "workshop variablies", Selectable.Multi, false) {


        @Override
        public Optional<IPluginStore<WorkshopVariable>> pluginStore(
                IPluginContext pluginContext, UploadPluginMeta pluginMeta, List<Descriptor.ParseDescribable<?>> dlist) {
            for (Descriptor.ParseDescribable<?> d : dlist) {
                if (d.getInstance() instanceof IdentityName idInstant) {
                    OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(pluginMeta);
                    meta.setPluginIdVal(idInstant.identityValue());
                }
            }
            return Optional.of(this.getPluginStore(pluginContext, pluginMeta));
        }

        @Override
        public IPluginStore<WorkshopVariable> getPluginStore(IPluginContext pluginContext, UploadPluginMeta pluginMeta) {
            //return IPluginStore.noSaveStore(pluginMeta);
            return Objects.requireNonNull(storeGetter.getPluginStore(
                            new OntologyPluginMeta(pluginMeta).setPersistence()
                            , Optional.of(pluginMeta.getExtraParam(OntologyDomain.KEY_WORKSHOP)))
                    , "pluginStore can not be null");
        }
    };

    /**
     * 变量 CRUD 的参数名，均为显式传入 —— 变量的 Descriptor 不是
     * {@code OntologyDomainManipulate.BasicDesc} 的子类，没有可从插件元数据推断 domain 的上下文。
     */
    public static final String PARAM_ONTOLOGY_DOMAIN_ID = "ontologyDomainId";
    public static final String PARAM_MODULE_NAME = OntologyDomain.KEY_WORKSHOP;
    /**
     * 变量的寻址参数：传的是变量的 <b>name</b> 而非曾经的 UUID id。
     * 叫 id 会与「存的是 UUID」这一读法冲突，故改名。
     */
    public static final String PARAM_VARIABLE_NAME = "variableName";

    public static final String KEY_NAME = "name";
    public static final String KEY_DEFINITION_CONFIG = "definitionConfig";
    /**
     * 变量类型在实例 JSON <b>顶层</b>的键名（枚举常量名，如 {@code OBJECT_SET_FILTER}）。
     *
     * @see #toVariableJSON(WorkshopVariable)
     */
    public static final String KEY_VARIABLE_TYPE = "variableType";

    /**
     * 模块内唯一引用名（大小写不敏感），widget 通过它反向引用变量。
     *
     * <p>这同时是 {@link IdentityName} 要求的<em>唯一</em>一个 {@code identity = true} 字段 ——
     * 框架的 {@code Descriptor.getPropertyTypes()} 会校验数量，多一个少一个都直接抛异常。
     *
     * <p>它决定变量的落盘文件名
     * （{@code ontology/{domain}/workshop/{moduleName}/{name}.xml}），
     * 因此<b>一经落盘即不可修改</b>。这条约束是结构性成立的、不靠额外校验：
     * 更新请求按 name 寻址（{@link #PARAM_VARIABLE_NAME}），所以请求里的 name 必然是
     * 磁盘上那个 name，"改名"无从表达 —— 对一个已存在的名字做 create 会被唯一性校验拒绝，
     * 对一个不存在的名字做 update 则找不到目标。
     *
     * <p>落盘前统一做 {@link #normalizeName(String)} 归一化，以免在 macOS / Windows 这类
     * 大小写不敏感的文件系统上出现 {@code Foo.xml} 与 {@code foo.xml} 互相覆盖。
     *
     * <p>唯一性由 {@code WorkshopModuleService} 在落盘前校验。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT,
            validate = {Validator.require, Validator.identity})
    public String name;

    /**
     * name 的归一化：去空白 + 转小写。
     *
     * <p>归一化必须落在<b>写入路径</b>（{@link #persistVariable}）而不是查询路径，
     * 否则内存里的 name、Map 的键、磁盘文件名三者会出现大小写不一致的三种形态。
     * 调用方在比较 name 之前也应先归一化。
     */
    public static String normalizeName(String name) {
        return name == null ? null : name.trim().toLowerCase();
    }

    /**
     * 值怎么算，见 {@link VariableDefinitionConfig}。
     * 具体子类的 Java 类型<em>即是</em>「定义类型」本身，因此没有平行的类型字段。
     *
     * <p>本字段的候选 impl 由 {@link BasicDescriptor} 按子类代表的 {@link VariableType} 收敛。
     */
    @FormField(ordinal = 1, validate = {Validator.require})
    public VariableDefinitionConfig definitionConfig;

    /**
     * 依赖传播时是否自动重算，仅 AUTOMATIC 会随上游变更自动传播
     */
    @FormField(ordinal = 2, type = FormFieldType.ENUM)
    public RecomputeBehavior recomputeBehavior = RecomputeBehavior.AUTOMATIC;

    /**
     * 变量与外部接口的输入映射（模块间变量传递）。
     *
     * <p>「开 / 关」由<b>子类类型</b>表达（{@link MappingInterfaceConfig} /
     * {@link NoneInterfaceConfig}），不是实例上的布尔字段。因此这里
     * <b>不能</b>给 {@code @FormField} 指定 {@code type}：字段类型是
     * {@code Describable} 时框架自动生成 impl 选择器，指定 {@code SELECTABLE}
     * 会在运行期报错。默认项由 {@code WorkshopVariable.json} 的
     * {@code dftVal: "off"} 决定 —— 它按 {@code displayName} 匹配子类，
     * 故「关闭」子类的 {@code getDisplayName()} 必须返回 {@code Descriptor.SWITCH_OFF}。
     */
    @FormField(ordinal = 4)
    public VariableInterfaceConfig interfaceConfig;

    /**
     * 变量值变化后的页面跳转行为。开关机制同 {@link #interfaceConfig}。
     */
    @FormField(ordinal = 5)
    public VariableRoutingConfig routingConfig;

    /**
     * 变量值的持久化策略。开关机制同 {@link #interfaceConfig}。
     */
    @FormField(ordinal = 6)
    public VariableStateSavingConfig stateSavingConfig;


    /**
     * 本实例代表的变量类型 —— 由子类固化为常量，取代原先的 {@code type} 字段。
     *
     * <p>这是本类与 {@code ...workshop.model.variable} 包下 12 个子类之间唯一的约定，
     * 同时也是 {@link BasicDescriptor} 注入 {@code definitionConfig} 候选过滤脚本的依据。
     */
    public abstract VariableType getVariableType();

    /**
     * @throws IllegalStateException name 为空 —— identity 字段没有值属于链路上的缺陷，
     *                               此处不兜底生成（取值恒为 {@link #name}，不做替换）
     */
    @Override
    public String identityValue() {
        if (this.name == null) {
            throw new IllegalStateException("WorkshopVariable name can not be null");
        }
        return this.name;
    }

    /**
     * 模块内唯一引用名（大小写不敏感）
     */
    public String getName() {
        return this.name;
    }

    /**
     * 值怎么算，具体子类的 Java 类型即是「定义类型」本身
     */
    public VariableDefinitionConfig getDefinitionConfig() {
        return this.definitionConfig;
    }

    // ==================================================================
    //  序列化
    // ==================================================================

    /**
     * 变量 → 前端可直接回填的表单结构。
     *
     * <p>{@code DescribableJSON.getItemJson()} 产出 {@code {impl, displayName, vals}}：
     * {@code impl} 是变量<b>具体子类</b>的 FQCN（如 {@code StringVariable}），前端据此取回
     * 对应子类的 descriptor 来打开编辑表单；{@code vals} 是平铺的字段，其中嵌套的
     * {@code definitionConfig} 以自己的 {@code impl} 表达具体子类。
     *
     * <p>另外在<b>顶层</b>补一个 {@link #KEY_VARIABLE_TYPE}，供前端判断变量类型而不必自己
     * 从 FQCN 反推。刻意不放进 {@code vals}：那是要回填成表单字段的结构，
     * 多一个并非字段的键会被当成未知表单项。
     *
     * <p>模块侧下发变量列表（{@code WorkshopModule} 的 module payload）与
     * {@code variable_list} 端点分支共用本方法，保证两处 JSON 形态一致。
     */
    public static JSONObject toVariableJSON(WorkshopVariable variable) throws Exception {
        JSONObject itemJson = new DescribableJSON<>(variable).getItemJson();
        VariableType variableType = variable.getVariableType();
        itemJson.put(KEY_VARIABLE_TYPE, variableType == null ? null : variableType.name());
        return itemJson;
    }

    // ==================================================================
    //  持久化
    // ==================================================================

    /**
     * 标准 {@code plugin_action} 链路（{@link IPluginStore#noSaveStore}）的落盘入口 ——
     * 前端 {@code PluginsComponent.openPluginDialog()} 打开的单步配置表单提交时就走到这里。
     *
     * <p>存储位置由插件元数据的 extraParam 显式传入（{@code ontologyDomainId} / {@code moduleName}）：
     * 本类不是 {@code OntologyDomainManipulate.BasicDesc} 的子类，
     * 没有可从元数据推断 domain 的上下文。是新建还是更新由 {@code pluginMeta.isUpdate()}
     * （即 extraParam {@code update_true}）决定，两者最终都路由到 {@link #persistVariable}。
     */
    @Override
    public void manipuldateProcess(IPluginContext pluginContext, UploadPluginMeta pluginMeta,
                                   Optional<Context> context) {
        String ontologyDomainId = pluginMeta.getExtraParam(PARAM_ONTOLOGY_DOMAIN_ID);
        String moduleName = pluginMeta.getExtraParam(PARAM_MODULE_NAME);
        if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
            throw new IllegalStateException("plugin meta extra param '" + PARAM_ONTOLOGY_DOMAIN_ID + "' and '"
                    + PARAM_MODULE_NAME + "' must not be empty");
        }
        persistVariable(pluginContext, context, ontologyDomainId, moduleName, this, pluginMeta.isUpdate());
    }

    /**
     * 标准保存链路（{@code PluginStore#setPlugins}）的写后回调 —— 变量落盘成功后让
     * {@link WorkshopModule} 的服务端快照失效，否则模块 GET 会一直下发保存前的变量列表。
     *
     * <p><b>为什么不能靠 {@link #manipuldateProcess}</b>：那条入口只在
     * {@code IPluginStore.noSaveStore} 上被调用（{@code PluginItems#getStore} 只在子表单实例
     * 是 {@code IStoreSelfManagement} 时才选它），而变量用的是真实持久化 store，所以
     * {@link #persistVariable} 里的 {@code invalidateWorkshopData} 在真实保存路径上永远
     * 不执行。这里补的正是这个缺口。
     *
     * <p>domain / module 从 context 里的 {@link UploadPluginMeta} 取（
     * {@code PluginItemsParser#parsePluginItems} 已 {@code putPluginMeta}）。注意 extraParam
     * 的键名是 {@code ontology_<domain>} / {@code workshop_<module>}，即
     * {@link OntologyDomain#NAME_ONTOLOGY_DOMAIN} / {@link OntologyDomain#KEY_WORKSHOP}，
     * <b>不是</b>自定义 CRUD 端点用的 {@code ontologyDomainId} / {@code moduleName} ——
     * 那两个键在上传元数据里根本不存在，写错的表现是失效静默不执行。
     */
    @Override
    public void afterSaved(IPluginContext pluginContext, Optional<Context> context) {
        // 文件已经写成功了，这里抛出只会把一次成功的保存报成失败；失效本身失败也无害
        // （下次写布局会把 generation 顶上去），故整体吞掉
        try {
            Context ctx = context.orElse(null);
            if (ctx == null) {
                // 直接调 setPlugins 且不传 Context 的调用方（含单测）：退回请求线程的上下文
                IPluginContext threadCtx = IPluginContext.getThreadLocalInstance();
                ctx = threadCtx == null ? null : threadCtx.getContext();
            }
            if (ctx == null) {
                return;
            }
            UploadPluginMeta meta = (UploadPluginMeta.createPluginMeta(ctx, true));

            WorkshopModule.invalidateWorkshopData(
                    meta.getExtraParam(OntologyDomain.NAME_ONTOLOGY_DOMAIN),
                    meta.getExtraParam(OntologyDomain.KEY_WORKSHOP));
        } catch (RuntimeException e) {
            logger.warn("invalidate workshop data after variable saved faild", e);
        }
    }

    /**
     * 变量落盘，供 {@link #manipuldateProcess}（标准 plugin_action 链路）使用。
     *
     * <p>「变量类型 ↔ 定义方式」的落盘守卫也收敛在此：校验放在写入路径上才绕不过去。
     */
    public static void persistVariable(IPluginContext pluginContext, Optional<Context> context,
                                       String ontologyDomainId, String moduleName,
                                       WorkshopVariable variable, boolean update) {
        // name 即落盘文件名，必须在写下之前归一化：内存值、Map 键、磁盘文件名三者
        // 只能有一种大小写形态，否则会出现「列表里看得到、按名字却查不到」的鬼影变量
        variable.name = normalizeName(variable.name);
        validateDefinition(variable);
        WorkshopModuleService service = WorkshopModule.DefaultDescriptor.workshopModuleSvc;
        if (update) {
            service.updateVariable(pluginContext, context, ontologyDomainId, moduleName, variable);
        } else {
            service.addVariable(pluginContext, context, ontologyDomainId, moduleName, variable);
        }
        // 变量同样挂在模块实例上（WorkshopModule#variables），写后让下一次读取整体重建
        WorkshopModule.invalidateWorkshopData(ontologyDomainId, moduleName);
    }

    /**
     * 删除变量的落盘文件
     * （{@code ontology/{domain}/workshop/{moduleName}/{@value #VARIABLE_DIR_NAME}/{name}.xml}）。
     *
     * <p>与 {@link #persistVariable} 同一套存储约定：文件名取 {@link #normalizeName(String)}
     * 归一化后的 name（写入路径做了归一化，删除路径必须做同样的归一化才能命中同一个文件）；
     * 文件名编码与 {@code BaiscAssistStoreGetter.getPluginStore} 里 {@code Key.getStoreFile()}
     * 的 {@code getPluginFileName(name)} 形态逐字对齐。KeyedPluginStore 没有删除 API
     * （{@code AbstractWorkshopEntityStore#delete} 也是直接删文件的同一做法），所以收尾三件事：
     * 删文件、{@link IPluginStore#cleanPlugins()} 清掉进程内插件缓存（KeyedPluginStore 按 Key
     * 缓存在 TIS 中，不清的话后续 {@code getPlugin()} 还会返回已删除的实例）、
     * {@link WorkshopModule#invalidateWorkshopData} 让模块快照整体重建。
     * 为了命中同一个缓存实例，这里构造的 meta 与 {@code BaiscAssistStoreGetter#load} 逐字一致。
     *
     * <p>删除前的引用校验不在这里 —— 见 {@code WorkshopModuleService#deleteVariable}。
     *
     * @return 是否真的删除了文件；{@code false} 表示该变量本就不存在
     */
    public static boolean deleteStored(String ontologyDomainId, String moduleName, String variableName) {
        if (StringUtils.isEmpty(ontologyDomainId) || StringUtils.isEmpty(moduleName)) {
            throw new IllegalArgumentException("param ontologyDomainId and moduleName can not be empty");
        }
        if (StringUtils.isEmpty(variableName)) {
            throw new IllegalArgumentException("param variableName can not be empty");
        }
        String pluginIdVal = normalizeName(variableName);
        File variableFile = new File(storeGetter.getAssistRootDir(ontologyDomainId, Optional.of(moduleName)),
                getPluginFileName(pluginIdVal));
        boolean deleted = false;
        if (variableFile.isFile()) {
            try {
                FileUtils.forceDelete(variableFile);
                deleted = true;
            } catch (IOException e) {
                throw new IllegalStateException("delete file:" + variableFile.getAbsolutePath() + " faild", e);
            }
        }
        UploadPluginMeta pluginMeta = UploadPluginMeta.create(ONTOLOGY) //
                .putExtraParams(KEY_START_PERSISTENCE, Boolean.TRUE.toString()) //
                .putExtraParams(NAME_ONTOLOGY_DOMAIN, ontologyDomainId) //
                .putExtraParams(IdentityName.PLUGIN_IDENTITY_NAME, pluginIdVal);
        storeGetter.getPluginStore(OntologyPluginMeta.createPluginMeta(pluginMeta), Optional.of(moduleName))
                .unsaveCast().cleanPlugins();
        WorkshopModule.invalidateWorkshopData(ontologyDomainId, moduleName);
        return deleted;
    }

    /**
     * 校验 (type, definitionConfig) 组合落在
     * {@link VariableDefinitionConfig#TYPE_DEFINITIONS} 允许的范围内。
     *
     * <p>表单侧的 {@code subDescEnumFilter} 已经把非法组合从下拉里滤掉了，但那只是体验：
     * 绕过前端直接 POST 仍能造出「数值类型的对象集合」这类自相矛盾的状态——这正是当初删掉
     * {@code definitionType} 字段想避免的一类问题。因此落盘前在此兜底。
     *
     * @see VariableDefinitionConfig#supports(VariableType, com.qlangtech.tis.extension.Descriptor)
     */
    public static void validateDefinition(WorkshopVariable variable) {
        VariableType type = variable.getVariableType();
        VariableDefinitionConfig definitionConfig = variable.getDefinitionConfig();
        if (type == null || definitionConfig == null) {
            // 缺值由 @FormField(validate = {Validator.require}) 在表单侧拦截，这里不重复报错
            return;
        }
        if (!VariableDefinitionConfig.supports(type, definitionConfig.getDescriptor())) {
            throw new IllegalStateException("变量类型 " + type + " 不能由 "
                    + definitionName(definitionConfig.getClass().getName()) + " 定义，可用的是："
                    + supportedDefinitionNames(type));
        }
    }

    /**
     * 列出某变量类型允许的全部定义方式。
     * <p>
     * 只用 descriptor 的 {@code Class} 推导名字、不实例化 descriptor：构造 descriptor
     * 可能有副作用（如注册 select options），只为拼一条报错信息不值得。
     */
    private static String supportedDefinitionNames(VariableType type) {
        return VariableDefinitionConfig.definitionsOf(type).stream() //
                .map(descClazz -> definitionName(descClazz.getName())) //
                .sorted() //
                .collect(Collectors.joining(", "));
    }

    /**
     * {@code com.qlangtech...definition.StaticConfig$DefaultDescriptor} → {@code StaticConfig}
     */
    private static String definitionName(String descClazzName) {
        int nested = descClazzName.indexOf('$');
        String outer = nested > -1 ? descClazzName.substring(0, nested) : descClazzName;
        return outer.substring(outer.lastIndexOf('.') + 1);
    }

    public static class WorkshopVariableStoreGetter extends BasicWorkshopStoreGetter<WorkshopVariable> {

        @Override
        protected Class<WorkshopVariable> getPluginType() {
            return WorkshopVariable.class;
        }

        @Override
        public File getAssistRootDir(String ontologyName, Optional<String> submodule) {
            return new File(super.getAssistRootDir(ontologyName, submodule), VARIABLE_DIR_NAME);
        }
    }

    // ==================================================================
    //  描述符基类
    // ==================================================================

    /**
     * 12 个变量类型子类共享的 descriptor 基类。
     *
     * <h3>它解决的唯一问题：definitionConfig 的候选集收敛</h3>
     * 变量类型与定义方式是多对多的（见 {@link VariableDefinitionConfig#TYPE_DEFINITIONS}），
     * 表单上必须只列出与当前类型兼容的那些。类型如今是子类的静态属性，因此收敛脚本可以
     * 在<strong>构造期</strong>写死，不再需要 {@code MultiStepsSupportHost} 那套读取上一步实例的
     * 运行时上下文。
     *
     * <p>TIS 没有 descriptor 层的候选过滤钩子，唯一的注入口是字段级 extra props 上的
     * {@code subDescEnumFilter}（消费方 {@code PropertyType.applicableDescriptors(boolean)}）。
     * 本构造器经共享 API {@link PluginExtraProps.Props#setDescFilter(Class, String, Object...)}
     * （显式方法名变体，过滤入口是 {@link VariableDefinitionConfig#applicableDefinitions}）
     * 向 {@link Descriptor#fieldExtraDescs} 写入该键：
     * {@code PluginExtraProps.load()} 会把 {@code fieldExtraDescs} <b>最后</b>合并到各类
     * {@code .json} 之上，因此基类 {@code WorkshopVariable.json} 里 {@code definitionConfig}
     * 的 label / help 会被保留（合并是按 key 递归深合并），这里只需加一个叶子键。
     *
     * <p>Groovy 产物的类名是 {@code <子类 SimpleName>_definitionConfig_SubFilter} —— 逐子类唯一，
     * 不会在 Groovy 的类缓存里互相覆盖（{@code PropertyType} 取的是具体子类作为 ownerClazz）。
     */
    public abstract static class BasicDescriptor extends Descriptor<WorkshopVariable>
            implements DescriptorUseableShortComment, IEndTypeGetter, WorkshopCptTypeGetter {

        private final VariableType variableType;

        protected BasicDescriptor(VariableType variableType) {
            this.variableType = Objects.requireNonNull(variableType, "variableType can not be null");

            PluginExtraProps.Props props = this.fieldExtraDescs.getProp(KEY_DEFINITION_CONFIG);
            // 候选裁剪走共享 API setDescFilter（显式方法名变体，过滤入口是 applicableDefinitions
            // 而非约定名 descFilter）：枚举常量实参编进脚本为 VariableType 枚举字面量，
            // 生成的脚本形如 return ...VariableDefinitionConfig.applicableDefinitions(desc, VariableType.XXX);
            props.setDescFilter(VariableDefinitionConfig.class, "applicableDefinitions", variableType);
            // 类型已是静态事实，help 可一并写死；覆盖基类 json 里的通用兜底文案
            props.getProps().put(Option.KEY_HELP,
                    "为'" + variableType.shortComment() + "'类型选择定义方式");
        }

//        protected IPluginStore<WorkshopVariable> getPluginStore(UploadPluginMeta pluginMeta) {
//
//        }

//        @Override
//        public void httpProcess(IControlMsgHandler paramGetter, IPluginContext pluginContext, Context context) throws Exception {
//            pluginContext.getJSONPostContent();
//
//            List<UploadPluginMeta> plugins = pluginContext.getPluginMeta();
//
//            for (UploadPluginMeta meta : plugins) {
//                IPluginStore pluginStore = this.getPluginStore(meta);
//                pluginStore.setPlugins(pluginContext, Optional.of(context), );
//                return;
//            }
//
//            //  getPluginStore().setPlugins();
//
//            //  super.httpProcess(paramGetter, pluginContext, context);
//        }

        public VariableType getVariableType() {
            return this.variableType;
        }

        /**
         * 变量类型的图标直接取自 {@link VariableType#getEndType()}。
         *
         * <p>此前这里走的是 {@link IEndTypeGetter} 的默认实现（恒 {@code EndType.Blank}），
         * 因此变量类型选择器上的 12 个子类全是同一个空白图标。类型本身已经有确定
         * 的图标口径，Descriptor 只要转发即可，不必再维护一张映射表。
         */
        @Override
        public EndType getEndType() {
            return this.variableType.getEndType();
        }

        @Override
        public WorkshopCptType getWorkshopCptType() {
            return WorkshopCptType.Variable;
        }

        /**
         * 插件选择器上显示的名称，如「字符串变量」
         */
        @Override
        public String getDisplayName() {
            return this.variableType.name();
        }

        /**
         * 供变量类型选择器展示的一句话说明，直接复用枚举上已有的中文短描述，
         * 类型的中文名因此只维护一份。
         */
        @Override
        public String shortComment() {
            return this.variableType.shortComment() + "类型参数";
        }
    }
}
