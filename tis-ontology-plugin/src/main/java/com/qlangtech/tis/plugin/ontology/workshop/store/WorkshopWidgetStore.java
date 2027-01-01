package com.qlangtech.tis.plugin.ontology.workshop.store;

import com.qlangtech.tis.extension.impl.XmlFile;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.AbstractMetricValueType;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.MetricConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric.SecondaryMetricConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ChartPieWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.GanttChartWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.PivotTableWidget;

import java.io.File;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * Workshop Widget 的独立落盘存储（一个 widget 一个文件）。
 *
 * <pre>
 *   {TIS.pluginCfgRoot}/ontology/{domain}/workshop/{moduleName}/widgets/{encodedName}.xml
 * </pre>
 *
 * <p>widget 的 identity 现在是前端创建时生成的 UUID {@code id}（与 page / section /
 * overlay 同口径）。文件名仍走 URL 编码（见 {@link #getStorageKey(String)}）：
 * UUID 编码后原样不变；保留编码是为了兼容存量数据 —— 旧版 widget 的 identity 是
 * 用户可编辑的 {@code name}，可能含中文、空格、括号（如 {@code Widget 1}、
 * {@code xxx (副本)}），既不能直接拼进文件路径，也必须映射回原来的文件名。
 *
 * <p>widget 与 section 的归属由 {@link WorkshopWidget#sectionId} 表达，
 * 加载后由模块重建树时按该字段挂回。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/10/22
 */
public class WorkshopWidgetStore extends AbstractWorkshopEntityStore<WorkshopWidget> {

    public static final String WIDGETS_DIR_NAME = "widgets";

    static {
        // 存量 XML 兼容：WorkshopWidget 的 id 字段原名 name，旧 widget 文件的元素名是 <name>。
        // TIS 的 XStream2 未开启注解自动处理，@XStreamAlias 不生效，只能在共享实例上显式注册。
        // FieldAliasingMapper 沿父类链查找别名，注册一次即覆盖全部具体 Widget 子类；读写双向生效。
        XmlFile.DEFAULT_XSTREAM.aliasField("name", WorkshopWidget.class, "id");

        // 存量 XML 兼容：PivotTableWidget 的 measureProperty / aggregation 单度量字段已由
        // metrics（MULTI_DESCRIBLE_PLUGIN 度量列表）取代（2026-12）。已落盘 widget 文件里仍有
        // <measureProperty> / <aggregation> 元素，不 omit 的话 doUnmarshal 走 handleUnknownField
        // 抛 UnknownFieldException，整个 module 加载直接失败（口径同 WorkshopOverlayStore）。
        // omitField 让旧元素读取时静默丢弃、也不再回写；旧的单度量配置无法无损迁移
        // （metrics 元素行需要 name identity），涉及存量透视表需重新配置度量。
        XmlFile.DEFAULT_XSTREAM.omitField(PivotTableWidget.class, "measureProperty");
        XmlFile.DEFAULT_XSTREAM.omitField(PivotTableWidget.class, "aggregation");

        // 存量 XML 兼容：ChartPieWidget 的 valueProperty 单值字段已由 aggregation 多态字段取代
        // （聚合属性随实现走，2026-12 对齐 Palantir「Group by + Aggregation」）。已落盘 widget
        // 文件里仍有 <valueProperty> 元素，不 omit 读取时 UnknownFieldException、整个 module
        // 加载直接失败（口径同上）。omitField 让旧元素静默丢弃、也不再回写；存量饼图的
        // 聚合方式回到默认 Count，需重新配置聚合方式与聚合属性。
        XmlFile.DEFAULT_XSTREAM.omitField(ChartPieWidget.class, "valueProperty");

        // 存量 XML 兼容：GanttChartWidget 的单层四字段已由 layers 多图层 type-13 取代
        // （2026-12 对齐 Palantir「Data layers」）。已落盘 widget 文件里仍有这四个元素，
        // 不 omit 读取时 UnknownFieldException、整个 module 加载直接失败（口径同上）。
        // 存量甘特图无法无损迁移（层需要 title identity），涉及存量需按图层重配。
        XmlFile.DEFAULT_XSTREAM.omitField(GanttChartWidget.class, "objectSetVar");
        XmlFile.DEFAULT_XSTREAM.omitField(GanttChartWidget.class, "labelProp");
        XmlFile.DEFAULT_XSTREAM.omitField(GanttChartWidget.class, "startProp");
        XmlFile.DEFAULT_XSTREAM.omitField(GanttChartWidget.class, "endProp");

        // 存量 XML 兼容：MetricConfig / SecondaryMetricConfig 的 valueVariable / numericFormatting
        // 平铺字段已下沉到 valueType 多态实现（AbstractMetricValueType 两态，2026-12）。这两个
        // 字段名在新类上已不存在，不 omit 读取时直接 UnknownFieldException（口径同上）。
        XmlFile.DEFAULT_XSTREAM.omitField(MetricConfig.class, "valueVariable");
        XmlFile.DEFAULT_XSTREAM.omitField(MetricConfig.class, "numericFormatting");
        XmlFile.DEFAULT_XSTREAM.omitField(SecondaryMetricConfig.class, "valueVariable");
        XmlFile.DEFAULT_XSTREAM.omitField(SecondaryMetricConfig.class, "numericFormatting");

        // 存量 XML 兼容：ObjectTableWidget 的 itemManipulate（嵌套 ObjTabRowItemManipulate
        // 单元素）已由 itemManipulates（type-13 列表，元素 ObjTabRowAction）取代（2027-01）。
        // 已落盘 widget 文件里仍有 <itemManipulate> 元素，不 omit 读取时 UnknownFieldException、
        // 整个 module 加载直接失败（口径同上）。omitField 让旧元素静默丢弃、也不再回写；
        // 旧嵌套配置无法无损迁移（列表行需要 role identity），涉及存量表格需重新配置行级动作。
        XmlFile.DEFAULT_XSTREAM.omitField(ObjectTableWidget.class, "itemManipulate");

        // 同名字段换类型：旧 <valueType> 枚举串撞上新的多态字段，抽象类型无 class 属性无法
        // 构造（探针实证抛 InstantiationException）。LegacyEnumShapeConverter 按旧枚举串还原
        // 对应档位实现（STRING 指标不漂成 NUMBER），优先级必须高于 TISCompositConvert 的
        // PRIORITY_VERY_HIGH —— 本 XStream 版本该常量是 10000（dumpConverterRegistry 实测），
        // 故取 20000。
        XmlFile.DEFAULT_XSTREAM.registerConverter(
                new AbstractMetricValueType.LegacyEnumShapeConverter(), 20000);
    }

    private static final WorkshopWidgetStoreGetter storeGetter = new WorkshopWidgetStoreGetter();

    private WorkshopWidgetStore(String ontologyDomainId, String moduleName) {
        super(ontologyDomainId, moduleName);
    }

    public static WorkshopWidgetStore create(String ontologyDomainId, String moduleName) {
        return new WorkshopWidgetStore(ontologyDomainId, moduleName);
    }

    @Override
    protected String getStoreDirName() {
        return WIDGETS_DIR_NAME;
    }

    @Override
    protected BasicWorkshopStoreGetter<WorkshopWidget> getStoreGetter() {
        return storeGetter;
    }

    /**
     * 新数据是 UUID，编码后原样不变；存量 identity 可能含中文 / 空格 / 括号，
     * 不能直接当文件名 —— 统一编码成安全且单射的 key。
     */
    @Override
    protected String getStorageKey(String identity) {
        return encodeIdentity(identity);
    }

    /**
     * {@code widgets/} 与 {@link WorkshopWidgetDisplayStore} 共用，后者写的
     * {@code {id}_display.xml} 不归本 store 管 —— 列表与差集删除都要跳过。
     */
    @Override
    protected boolean acceptStorageKey(String storageKey) {
        return !storageKey.endsWith(WorkshopWidgetDisplayStore.DISPLAY_SUFFIX);
    }

    /**
     * 按「所属 section → section 内序号 → name」排序
     */
    @Override
    public List<WorkshopWidget> listAll() {
        List<WorkshopWidget> widgets = super.listAll();
        widgets.sort(Comparator
                .comparing((WorkshopWidget w) -> w.sectionId == null ? "" : w.sectionId)
                .thenComparingInt(w -> w.sortOrder == null ? 0 : w.sortOrder)
                .thenComparing(WorkshopWidget::identityValue));
        return widgets;
    }

    public static class WorkshopWidgetStoreGetter extends BasicWorkshopStoreGetter<WorkshopWidget> {

        @Override
        protected Class<WorkshopWidget> getPluginType() {
            return WorkshopWidget.class;
        }

        @Override
        public File getAssistRootDir(String ontologyName, Optional<String> submodule) {
            return new File(super.getAssistRootDir(ontologyName, submodule), WIDGETS_DIR_NAME);
        }
    }
}
