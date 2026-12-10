package com.qlangtech.tis.plugin.ontology.workshop.widget.impl;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.aggregation.TimeGranularity;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.pivottable.PivotDataProcessor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.pivottable.PivotMetricConfig;
import com.qlangtech.tis.plugin.utils.InputColor;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.RelevantFieldsContextAttrValMap;

import java.util.Collections;
import java.util.List;

/**
 * P1 Widget：透视表（Pivot Table）
 * <a href="https://gitee.com/qlangtech/palantir-study/blob/master/foundry/workshop/detail/04-widgets/widgets-pivot-table.md">...</a>
 * <p>
 * 基于 nz-table 动态列实现，绑定对象集变量，按行维度、列维度、多度量三维配置，
 * 聚合在数据库端完成（取数走 {@code get_data}，见 {@link PivotDataProcessor}）。
 *
 * <h3>聚合下推（2026-11 迁移）</h3>
 * 改造前本 widget 把对象集的<b>全部明细行</b>拉到浏览器里再用 JS 聚合 —— 是这条链路里最坏的形态
 * （行数越多越卡，且对象集的过滤条件要在前端重算一遍）。现在走 {@code get_data}，一次
 * {@code GROUP BY 行维度, 列维度} 的聚合在数据库里完成，前端只做「聚合行 → 宽表」的形状变换。
 * {@code count} 即 {@code COUNT(*)}（不数某列非空值）；{@code AggregationNotSupportedException}
 * 不捕获、不回落内存聚合（静默回落会让大表从「慢」变成「OOM」），前端收到 {@code !success}
 * 走 {@code reportDataInvalid}。
 *
 * <h3>多度量（2026-12，对齐 Palantir Aggregations）</h3>
 * 单 {@code measureProperty + aggregation} 升级为 {@code metrics} 度量列表
 * （type-13，元素类 {@link PivotMetricConfig}）：一次可摆多个度量，聚合方式新增
 * {@code cardinality}（基数）；引擎侧 {@code addMetric} 本就支持多指标（m0/m1/…），本次只是把
 * 配置面打开。响应里附 {@code metrics} 元数据数组（别名槽位与配置行的映射见
 * {@link PivotDataProcessor}，前端列头以它为准）。
 *
 * <h3>其余对齐项</h3>
 * <ul>
 *   <li>时间分桶（Palantir Time interval）：行/列维度为日期/时间戳属性时可配
 *       {@link TimeGranularity} + 粒度单位数，分组走 {@code GroupKey.temporal}；</li>
 *   <li>合计（Palantir Show totals）：行/列合计与交叉合计由二次聚合查询得出（对全部原始值
 *       做聚合，不是把单元格值再相加），开关 {@code rowTotals}/{@code columnTotals}；</li>
 *   <li>排序（Palantir Sort rows/Sort values）：聚合路径明确拒绝 ORDER BY 下推，行/列顺序
 *       由前端对聚合行排序（{@code rowSort}/{@code columnSort} 仅是给前端的配置）；</li>
 *   <li>选中写回（Palantir Selected filter）：{@code selectedFilterVar} 选中单元格后由前端
 *       把分组条件写回 OBJECT_SET_FILTER 型变量，供下游 widget 过滤；</li>
 *   <li>样式（Palantir Table style/Color）：{@code tableStyle}/{@code headerColor}。</li>
 * </ul>
 *
 * <p><b>分组数上限</b>：{@link com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria#DEFAULT_MAX_GROUPS}
 * （50000）。达到上限时 {@code truncated} 为 true，前端必须提示「结果已截断」，不能静默。
 *
 * <p><b>存量兼容</b>：原 {@code measureProperty}/{@code aggregation} 两字段已删
 * （由 {@code metrics} 取代），落盘 XML 里的旧元素在 {@code WorkshopWidgetStore} 静态块
 * omitField 兜底丢弃，旧度量配置需重新配置。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/9
 */
public class PivotTableWidget extends WorkshopWidget {

    public static final String KEY_OBJECT_SET_VAR = "objectSetVar";
    public static final String KEY_ROW_PROPERTY = "rowProperty";
    public static final String KEY_COLUMN_PROPERTY = "columnProperty";
    public static final String KEY_METRICS = "metrics";
    public static final String KEY_SELECTED_FILTER_VAR = "selectedFilterVar";
    public static final String KEY_ROW_TOTALS = "rowTotals";
    public static final String KEY_COLUMN_TOTALS = "columnTotals";
    public static final String KEY_ROW_SORT = "rowSort";
    public static final String KEY_COLUMN_SORT = "columnSort";
    public static final String KEY_TABLE_STYLE = "tableStyle";
    public static final String KEY_HEADER_COLOR = "headerColor";
    public static final String KEY_ROW_GRANULARITY = "rowGranularity";
    public static final String KEY_ROW_GRANULARITY_UNITS = "rowGranularityUnits";
    public static final String KEY_COLUMN_GRANULARITY = "columnGranularity";
    public static final String KEY_COLUMN_GRANULARITY_UNITS = "columnGranularityUnits";

    /** 对象集输入变量 */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 13, validate = {Validator.require})
    public String objectSetVar;

    /** 行维度属性 */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 14, validate = {Validator.require})
    public String rowProperty;

    /** 列维度属性 */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 15, validate = {Validator.require})
    public String columnProperty;

    // ordinal 16 / 17 留空：原 measureProperty / aggregation 单度量字段已由 metrics 度量列表取代
    // （按 WorkshopWidget 既有约定，删字段后序位留空、不重排）

    /**
     * 度量配置列表（type-13）。刻意不加 {@code require}：刚建好的透视表只选了维度还没配度量
     * 是合法中间态（先例 FilterListWidget.filters），空列表由取数时报错提示。
     */
    @FormField(ordinal = 18, desClazz = PivotMetricConfig.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<PivotMetricConfig> metrics;

    /**
     * 选中写回的过滤变量（OBJECT_SET_FILTER 型）：用户选中单元格/行头/列头后，前端把分组条件
     * 写回该变量，下游 widget 即可吃到过滤。留空 = 不启用。写回动作在前端完成，取数不读本字段。
     */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 19)
    public String selectedFilterVar;

    /** 在表格底部追加「合计」行（对全部原始值重新聚合，非单元格值相加） */
    @FormField(type = FormFieldType.ENUM, ordinal = 20)
    public Boolean rowTotals = Boolean.FALSE;

    /** 在表格右侧追加「合计」列 */
    @FormField(type = FormFieldType.ENUM, ordinal = 21)
    public Boolean columnTotals = Boolean.FALSE;

    /** 行维度取值排序（前端对聚合行排序；none = 保持服务端返回顺序） */
    @FormField(type = FormFieldType.ENUM, ordinal = 22)
    public DimensionSort rowSort = DimensionSort.none;

    /** 列维度取值排序 */
    @FormField(type = FormFieldType.ENUM, ordinal = 23)
    public DimensionSort columnSort = DimensionSort.none;

    /** 表格样式（Palantir Table style：Basic/Outlined/Banded rows） */
    @FormField(type = FormFieldType.ENUM, ordinal = 24)
    public TableStyle tableStyle = TableStyle.outlined;

    /** 表头颜色（#rrggbb），留空使用默认 */
    @FormField(type = FormFieldType.Color, ordinal = 25)
    public InputColor headerColor;

    /** 行维度时间分桶粒度（行属性为日期/时间戳时生效，留空不分桶） */
    @FormField(type = FormFieldType.ENUM, ordinal = 26)
    public TimeGranularity rowGranularity;

    /** 一个行刻度包含的粒度单位数（如 granularity=WEEK、units=2 即双周） */
    @FormField(type = FormFieldType.INT_NUMBER, ordinal = 27, validate = {Validator.integer}, advance = true)
    public Integer rowGranularityUnits = 1;

    /** 列维度时间分桶粒度 */
    @FormField(type = FormFieldType.ENUM, ordinal = 28)
    public TimeGranularity columnGranularity;

    /** 一个列刻度包含的粒度单位数 */
    @FormField(type = FormFieldType.INT_NUMBER, ordinal = 29, validate = {Validator.integer}, advance = true)
    public Integer columnGranularityUnits = 1;

    /**
     * XStream 反序列化不跑构造器与字段初值：早于字段新增落盘的 widget 文件里
     * 这些字段可能整个缺失，补默认值避免前端渲染 NPE（先例 TimelineWidget#readResolve）。
     */
    private Object readResolve() {
        if (this.rowTotals == null) {
            this.rowTotals = Boolean.FALSE;
        }
        if (this.columnTotals == null) {
            this.columnTotals = Boolean.FALSE;
        }
        if (this.rowSort == null) {
            this.rowSort = DimensionSort.none;
        }
        if (this.columnSort == null) {
            this.columnSort = DimensionSort.none;
        }
        if (this.tableStyle == null) {
            this.tableStyle = TableStyle.outlined;
        }
        if (this.rowGranularityUnits == null || this.rowGranularityUnits < 1) {
            this.rowGranularityUnits = 1;
        }
        if (this.columnGranularityUnits == null || this.columnGranularityUnits < 1) {
            this.columnGranularityUnits = 1;
        }
        return this;
    }

    @TISExtension
    public static class DescriptorImpl extends BaseWidgetDescriptor<IWorkshopWidget> {

        public DescriptorImpl() {
            super();

            // === 对象集变量选项（只列可查询的「对象集合定义」型）===
            this.registerSelectOptions(KEY_OBJECT_SET_VAR, WidgetOptionHelper.getObjectSetSourceVariableOptions());

            // === 级联属性字段：初始为空（未选 objectSetVar 时无选项）===
            this.registerSelectOptions(KEY_ROW_PROPERTY, Collections::emptyList);
            this.registerSelectOptions(KEY_COLUMN_PROPERTY, Collections::emptyList);

            // === 选中写回变量：OBJECT_SET_FILTER 型全量（filter-list 同款，先例 KEY_FILTER_OUTPUT_VAR）===
            this.registerSelectOptions(KEY_SELECTED_FILTER_VAR, WidgetOptionHelper.getObjectSetFilterVariableOptions());

            // === 级联管道（一条广播，三个目标同吃一份属性候选，先例 ChartLayer.dataSourceVar）===
            // 目标：rowProperty / columnProperty 两个普通字段 + metrics[].property（type-13 逐行回填）。
            // "metrics[].property" 前后端必须逐字一致 —— 拼错不报错，只静默拿不到候选。
            this.valueChangePipe(KEY_OBJECT_SET_VAR, KEY_ROW_PROPERTY, KEY_COLUMN_PROPERTY,
                    KEY_METRICS + "[]." + PivotMetricConfig.KEY_PROPERTY)
                    .render((pluginMeta, params) -> {
                        String selectedVar = params.getString(KEY_OBJECT_SET_VAR);
                        if (selectedVar == null) {
                            return Collections.emptyList();
                        }
                        return WidgetOptionHelper.getObjectPropertyOptions(
                                selectedVar, OntologyPluginMeta.createPluginMeta(pluginMeta));
                    });
        }

        /**
         * 服务端聚合取数，响应装配见 {@link PivotDataProcessor}。
         *
         * <p>白名单只列服务端取数要读的字段；{@code metrics} 是 type-13 宿主字段，列出 key 即可，
         * 嵌套的 name/property/aggregation 由 {@code createDescribable} 递归解析
         * （先例 ChartXYWidget 的 layers）。排序/样式/选中写回是纯前端渲染字段，取数不读，
         * 刻意不进白名单（先例 ChartXYWidget 的 showLegend）。
         */
        @Override
        public void httpProcess(IControlMsgHandler paramGetter, IPluginContext pluginContext, Context context) throws Exception {
            String methodType = paramGetter.getString("type");
            switch (methodType) {
                case "get_data": {
                    JSONObject postContent = pluginContext.getJSONPostContent();
                    RelevantFieldsContextAttrValMap<PivotTableWidget> attrs
                            = RelevantFieldsContextAttrValMap.createRelevantFieldsContext(paramGetter, context, postContent,
                            new RelevantFieldsContextAttrValMap.RelevantFieldKeys(KEY_OBJECT_SET_VAR) {
                                @Override
                                protected List<String> toFieldValiateRelevantKeysCreator(Descriptor descriptor) {
                                    return Lists.newArrayList(KEY_OBJECT_SET_VAR, KEY_ROW_PROPERTY,
                                            KEY_COLUMN_PROPERTY, KEY_METRICS,
                                            KEY_ROW_GRANULARITY, KEY_ROW_GRANULARITY_UNITS,
                                            KEY_COLUMN_GRANULARITY, KEY_COLUMN_GRANULARITY_UNITS,
                                            KEY_ROW_TOTALS, KEY_COLUMN_TOTALS);
                                }
                            });
                    if (!attrs.validate().isValid()) {
                        return;
                    }
                    PivotTableWidget widget = attrs.createPluginInstance();

                    paramGetter.setBizResult(context, PivotDataProcessor.process(paramGetter, widget));
                    return;
                }
                default:
                    throw new IllegalStateException("illegal methodType:" + methodType);
            }
        }

        @Override
        public String getDisplayName() {
            return "Pivot Table";
        }

        @Override
        public WorkShopWidgetType getWidgetType() {
            return WorkShopWidgetType.PIVOT_TABLE;
        }
    }

    /**
     * 维度取值排序（Palantir Sort rows / Sort values）。none = 保持服务端返回顺序 ——
     * 前端 pivot-transform 有哨兵用例钉住该语义（缺省时绝不隐性排序）。
     */
    public enum DimensionSort implements DescriptorUseableShortComment {
        none("不排序"), asc("升序"), desc("降序");

        public final String label;

        DimensionSort(String label) {
            this.label = label;
        }

        @Override
        public String shortComment() {
            return this.label;
        }
    }

    /**
     * 表格样式（Palantir Table style）。默认 outlined 与历史渲染（nzBordered=true）视觉连续，
     * 存量 widget 不漂移。
     */
    public enum TableStyle implements DescriptorUseableShortComment {
        basic("基础"), outlined("描边"), banded("斑马纹");

        public final String label;

        TableStyle(String label) {
            this.label = label;
        }

        @Override
        public String shortComment() {
            return this.label;
        }
    }
}
