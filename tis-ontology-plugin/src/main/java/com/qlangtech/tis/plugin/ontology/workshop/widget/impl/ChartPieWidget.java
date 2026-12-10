package com.qlangtech.tis.plugin.ontology.workshop.widget.impl;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie.PieDataProcessor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie.PieSegmentConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.AbstractLegendConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.AbstractSeriesAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.CountAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.LegendConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.RelevantFieldsContextAttrValMap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * P0 Widget：饼图（Chart Pie）
 * <a href="https://gitee.com/qlangtech/palantir-study/blob/master/foundry/workshop/detail/04-widgets/widgets-pie-chart.md">...</a>
 * <p>
 * 饼图 / 环形图：对象集按「分组属性」聚合（Group by + Aggregation，对齐 Palantir），
 * 每个分组值一个扇区；聚合方式走 chartxy 的多态六实现（count/sum/average/min/max/
 * approx unique count），取数在数据库端完成（见 {@link PieDataProcessor}）。
 *
 * <h3>聚合下推（2026-12 迁移，对齐 Palantir Pie Chart）</h3>
 * 改造前本 widget 拉明细行、每行一扇区（valueProperty 直读行值）——与 Palantir 的
 * 「分组+聚合」语义根本不同。改造后：{@code labelProperty} 升级为分组属性（Group by），
 * {@code valueProperty} 删除（聚合属性随聚合实现走，Count 无需属性、由其子类 json
 * disable 表达）；取数改为一次 {@code GROUP BY 分组属性} 的聚合下推，扇区值 = m0。
 * {@code AggregationNotSupportedException} 不捕获、不回落内存聚合（pivot/chartxy 同一立场），
 * 前端收到 {@code !success} 走 {@code reportDataInvalid}。存量饼图聚合方式回到默认
 * Count，需重新配置聚合方式与聚合属性。
 *
 * <h3>其余对齐项</h3>
 * <ul>
 *   <li>Legend（Palantir Legend）：{@code showLegend} 多态（off / 启用+方位），
 *       复用 chartxy 的 AbstractLegendConfig 体系，前端映射 Chart.js plugins.legend；</li>
 *   <li>Selection as filter：{@code selectionAsFilterVar} 选中扇区由前端把分组条件写回
 *       OBJECT_SET_FILTER 型变量（equals 谓词），供下游 widget 过滤；</li>
 *   <li>Radius（Palantir 连续可调内径）：{@code chartType} 二档保留（存量兼容 + Chart.js
 *       type 判别需要）+ {@code innerRadius} 百分比微调（doughnut 档生效）；</li>
 *   <li>Segment display：{@code segments} type-13 列表逐扇区覆盖图例文案 / 颜色 / 显隐
 *       （元素类 {@link PieSegmentConfig}）。</li>
 * </ul>
 *
 * <p><b>分组数上限</b>：{@code DEFAULT_MAX_GROUPS}（50000）；达到上限时 {@code truncated}
 * 为 true，前端必须提示「结果已截断」，不能静默。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/12
 */
public class ChartPieWidget extends WorkshopWidget {

    public static final String KEY_DATA_SOURCE_VAR = "dataSourceVar";
    public static final String KEY_LABEL_PROPERTY = "labelProperty";
    public static final String KEY_AGGREGATION = "aggregation";
    public static final String KEY_SHOW_LEGEND = "showLegend";
    public static final String KEY_SELECTION_AS_FILTER_VAR = "selectionAsFilterVar";
    public static final String KEY_INNER_RADIUS = "innerRadius";
    public static final String KEY_SEGMENTS = "segments";

    /** 饼图形态（二档保留：存量兼容 + Chart.js type 判别需要；内径细调见 innerRadius） */
    @FormField(type = FormFieldType.ENUM, ordinal = 9)
    public ChartType chartType = ChartType.pie;

    /** 数据来源：当前模块中的对象集合变量（options 由 Descriptor 动态供给） */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 10)
    public String dataSourceVar;

    /**
     * 分组属性（Group by）：每个取值一个扇区。
     * <p>
     * 选项随 {@code dataSourceVar} 级联（见 Descriptor 的 {@code valueChangePipe}），
     * 因此必须是<b>同层普通字段</b>（见 memory：valueChangePipe 要求 primary 是同层普通字段）。
     */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 12)
    public String labelProperty;

    // ordinal 13 留空：原 valueProperty 单值字段已由 aggregation 多态字段取代
    // （聚合属性随实现走；Count 无需属性，由其子类 json disable 表达）
    // （按 WorkshopWidget 既有约定，删字段后序位留空、不重排）

    /**
     * 聚合方式（多态，复用 chartxy 六实现）：count/sum/average/min/max/approx unique count。
     * 聚合属性（property）在实现上，候选由宿主级联管道 {@code "aggregation." + property} 供给
     * ——两段非列表路径，先例 MeasureRole / ObjectActionType。
     */
    @FormField(ordinal = 14, validate = {Validator.require})
    public AbstractSeriesAggregation aggregation = new CountAggregation();

    /** 图例（off / 启用两态多态），复用 chartxy 的 AbstractLegendConfig 体系 */
    @FormField(ordinal = 15, validate = {Validator.require})
    public AbstractLegendConfig showLegend = new LegendConfig();

    /**
     * 选中扇区写回的过滤变量（OBJECT_SET_FILTER 型）：前端把分组条件（equals 谓词）写回
     * 该变量，下游 widget 即可吃到过滤。留空 = 不启用。写回动作在前端完成，取数不读本字段。
     */
    @FormField(type = FormFieldType.SELECTABLE, ordinal = 16)
    public String selectionAsFilterVar;

    /**
     * 内径百分比（0-95，doughnut 档生效；pie 档强制 0）。null = 未配置 → Chart.js 默认
     * cutout 50%。越界由取数期校验拒绝。
     */
    @FormField(type = FormFieldType.INT_NUMBER, ordinal = 17, validate = {Validator.integer}, advance = true)
    public Integer innerRadius;

    /**
     * 逐扇区展示覆盖（type-13）：图例文案 / 颜色 / 默认显隐，见 {@link PieSegmentConfig}。
     * 刻意不加 {@code require}：逐扇区覆盖是可选增强（先例 pivot metrics）。
     */
    @FormField(ordinal = 18, desClazz = PieSegmentConfig.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<PieSegmentConfig> segments = new ArrayList<>();

    /**
     * XStream 反序列化不跑构造器与字段初值：早于字段新增落盘的 widget 文件里
     * 这些多态字段可能整个缺失，补默认值避免前端渲染 NPE（ChartXYWidget 同款）。
     */
    private Object readResolve() {
        if (this.aggregation == null) {
            this.aggregation = new CountAggregation();
        }
        if (this.showLegend == null) {
            this.showLegend = new LegendConfig();
        }
        if (this.segments == null) {
            this.segments = new ArrayList<>();
        }
        return this;
    }

    /** 饼图形态 */
    public enum ChartType implements com.qlangtech.tis.extension.DescriptorUseableShortComment {
        pie("饼图"), doughnut("环形图");
        public final String label;

        ChartType(String label) {
            this.label = label;
        }

        @Override
        public String shortComment() {
            return this.label;
        }
    }

    @TISExtension
    public static class DescriptorImpl extends BaseWidgetDescriptor<IWorkshopWidget> {

        /** 级联管道的嵌套目标：聚合实现内的属性字段（两段非列表路径，先例 MeasureRole） */
        public static final String TO_FIELD_AGGREGATION_PROPERTY
                = KEY_AGGREGATION + "." + AbstractSeriesAggregation.KEY_PROPERTY;

        public DescriptorImpl() {
            super();
            // 数据源只列「对象集合定义」的变量：本 widget 的 get_data 按对象集变量名取数，
            // 「函数计算 / 外部写入」定义的对象集没有可查询的 schema，取数时会抛 illegal type。
            this.registerSelectOptions(KEY_DATA_SOURCE_VAR, WidgetOptionHelper.getObjectSetSourceVariableOptions());

            // === 级联属性字段：初始为空（未选 dataSourceVar 时无选项）===
            this.registerSelectOptions(KEY_LABEL_PROPERTY, Collections::emptyList);

            // === 选中写回变量：OBJECT_SET_FILTER 型全量（ChartLayer.selectionAsFilterVar 先例）===
            this.registerSelectOptions(KEY_SELECTION_AS_FILTER_VAR, WidgetOptionHelper.getObjectSetFilterVariableOptions());

            // === 级联管道（一条广播，三个目标同吃一份属性候选，先例 ChartLayer.dataSourceVar）===
            // 目标：labelProperty（普通字段）+ "aggregation.property"（嵌套多态子表单的子属性，
            // 两段非列表路径——前端 item-prop-val 与编辑态回放均已支持）。
            // ⚠️ 字符串前后端逐字一致，拼错不报错只静默失效，故抽常量并由结构测试钉住。
            this.valueChangePipe(KEY_DATA_SOURCE_VAR, KEY_LABEL_PROPERTY, TO_FIELD_AGGREGATION_PROPERTY)
                    .render((pluginMeta, params) -> {
                        String selectedVar = params.getString(KEY_DATA_SOURCE_VAR);
                        if (selectedVar == null) {
                            return Collections.emptyList();
                        }
                        return WidgetOptionHelper.getObjectPropertyOptions(
                                selectedVar, OntologyPluginMeta.createPluginMeta(pluginMeta));
                    });
        }

        /**
         * 服务端聚合取数，响应装配见 {@link PieDataProcessor}。
         *
         * <p>白名单只列服务端取数要读的字段；{@code aggregation} 是嵌套多态字段，列出宿主 key
         * 即可，六实现的 property 由 {@code createDescribable} 递归解析
         * （先例 ChartXYWidget 的 layers）。排序/图例/选中写回/内径/segments 是纯前端渲染字段，
         * 取数不读，刻意不进白名单。
         */
        @Override
        public void httpProcess(IControlMsgHandler paramGetter, IPluginContext pluginContext, Context context) throws Exception {
            String methodType = paramGetter.getString("type");
            switch (methodType) {
                case "get_data": {
                    JSONObject postContent = pluginContext.getJSONPostContent();
                    // ⚠️ 白名单漏列某个字段 = 它恒为 null 且不报错（见 RelevantFieldsContextAttrValMap 的契约）
                    RelevantFieldsContextAttrValMap<ChartPieWidget> attrs
                            = RelevantFieldsContextAttrValMap.createRelevantFieldsContext(paramGetter, context, postContent,
                            new RelevantFieldsContextAttrValMap.RelevantFieldKeys(KEY_DATA_SOURCE_VAR) {
                                @Override
                                protected List<String> toFieldValiateRelevantKeysCreator(Descriptor descriptor) {
                                    return Lists.newArrayList(KEY_DATA_SOURCE_VAR, KEY_LABEL_PROPERTY, KEY_AGGREGATION);
                                }
                            });
                    if (!attrs.validate().isValid()) {
                        return;
                    }
                    ChartPieWidget widget = attrs.createPluginInstance();

                    paramGetter.setBizResult(context, PieDataProcessor.process(paramGetter, widget));
                    return;
                }
                default:
                    throw new IllegalStateException("illegal methodType:" + methodType);
            }
        }

        @Override
        public String getDisplayName() {
            return "Chart Pie";
        }

        @Override
        public WorkShopWidgetType getWidgetType() {
            return WorkShopWidgetType.CHART_PIE;
        }
    }
}
