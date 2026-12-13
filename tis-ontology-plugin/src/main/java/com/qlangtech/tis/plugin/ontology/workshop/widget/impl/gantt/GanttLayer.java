package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt;

import com.alibaba.citrus.turbine.Context;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;
import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 甘特图图层配置（Gantt Layer）
 *
 * <p>一个图层 = <b>一份数据源（对象集合变量）+ 一种事件类型 + 一条按开始时间排序的任务流</b>，
 * 多层合并渲染在同一张甘特图上。对标 Palantir Gantt Chart 的 <i>Data layers</i>
 * （「use multiple layers to aggregate temporal data across multiple object types as
 * events on a single Gantt chart」）。
 *
 * <h3>为什么 dataSourceVar 扁平在本类而不是多态子表单</h3>
 * {@code labelProp} / {@code eventType} 内的时间属性 / {@code groupByProperty} /
 * {@code hoverProperties} 每行的候选都要随数据源变量级联（{@code ValueChangePipe} 要求
 * primary 必须是<b>同 descriptor 的普通非 Describable 字段</b>），字段埋进子表单里级联
 * 就永远取不到。先例 {@code TimelineLayer#dataSourceVar}（论证原文见其类注释）。
 *
 * <h3>为什么数据源只列「对象集合定义」型变量</h3>
 * 图层要经 {@code get_data} 服务端取行，ExternalInput 型变量没有查询语义。写回载体请配
 * {@link #selectionVar}（那边的候选全量放开）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public class GanttLayer implements Describable<GanttLayer>, Serializable, IPluginStore.MultiDescribleElement {

    private static final long serialVersionUID = 1L;

    /**
     * 图层标题 —— <b>仅供构建者</b>在多图层配置中组织与识别用（图例条上也显示它）。
     * 同时是 {@code filtersByLayer} 请求参数的配对键。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String title;

    public static final String KEY_DATA_SOURCE_VAR = "dataSourceVar";
    public static final String KEY_LABEL_PROP = "labelProp";
    public static final String KEY_EVENT_TYPE = "eventType";
    public static final String KEY_GROUP_BY_PROPERTY = "groupByProperty";
    public static final String KEY_EVENT_COLOR = "eventColor";
    public static final String KEY_HOVER_PROPERTIES = "hoverProperties";
    public static final String KEY_SELECTION_VAR = "selectionVar";

    /**
     * 数据输入来源 —— 本图层的任务从哪个<b>对象集合定义</b>型变量来。
     * 级联管道的 primary（见类注释），不要下沉子表单。
     */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String dataSourceVar;

    /**
     * 任务标签属性 —— 任务条上 / 行头显示的名称。
     */
    @FormField(ordinal = 2, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String labelProp;

    /**
     * 事件类型（Time Range / Discrete 两态多态）—— 对标 Palantir 的 <i>Event type</i>。
     * 字段归各自子类后，「选了时刻事件却还留着结束时间属性」这种状态在类型层面
     * 不可表示（范式见 {@link AbstractGanttEventType}）。表单初值走
     * {@code GanttLayer.json} 的 {@code eventType.dftVal = "Time Range"}
     * （displayName 逐字匹配）；Java 初值只对代码里 new 出来的实例生效。
     */
    @FormField(ordinal = 3)
    public AbstractGanttEventType eventType = new TimeRangeEventType();

    /**
     * 行分组属性 —— 取值相同的任务归到同一行组，行头显示组值
     * （对标 Palantir 的 <i>Group by properties</i>）。留空 = 不分组，每任务独立行
     * （按 stacking 决定物理行布局）。
     */
    @FormField(ordinal = 4, type = FormFieldType.SELECTABLE)
    public String groupByProperty;

    /**
     * 事件配色（Default / Static 两态多态；Property/Dynamic 条件配色留待后续，
     * 见 {@link AbstractEventColor} 的 javadoc）。表单初值走
     * {@code GanttLayer.json} 的 {@code eventColor.dftVal = "Default"}。
     */
    @FormField(ordinal = 5, validate = {Validator.require})
    public AbstractEventColor eventColor = new DefaultEventColor();

    /**
     * 悬浮展示属性列表 —— 鼠标悬浮任务条时逐行「属性名: 值」展示
     * （对标 Palantir 的 <i>Properties on hover</i>）。不配 = 只展示任务标签与时间。
     * 行内 {@code property} 候选随 {@link #dataSourceVar} 级联（{@code []} 逐行回填）。
     */
    @FormField(ordinal = 6, desClazz = HoverProperty.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<HoverProperty> hoverProperties = new ArrayList<>();

    /**
     * 选中写回变量 —— 点击本图层的任务条后，把该任务对象<b>整行</b>写入这个
     * OBJECT_SET 变量（对标 Palantir 的 <i>Selected object set</i>）。
     * 候选放开为全量 OBJECT_SET（含 ExternalInput 外部写入型）。
     * <b>留空是合法状态</b>（不启用写回），故不挂 {@code Validator.require}。
     */
    @FormField(ordinal = 7, type = FormFieldType.SELECTABLE)
    public String selectionVar;

    @Override
    public String identityValue() {
        return this.title;
    }

    /**
     * 时间属性的类型校验谓词：必须是 {@link OntologyType#DATE} / {@link OntologyType#TIMESTAMP}，
     * 否则返回可直接展示给用户的错误描述，合法返回 {@code null}。
     *
     * <p>判据与文案范式照抄 {@code TimelineLayer.timestampFieldTypeViolation}。消费方：
     * 保存期 {@code validateMultiDescribleElement}（红字挂具体字段）、取数期 {@code fetchLayer} 兜底、单测
     * （Mockito 直构 {@link OntologyProperty} 三分支）。属性不在清单里时返回 {@code null}：
     * 属性被删/改名是另一个错误域，不越权拦截。
     */
    public static String temporalPropViolation(String layerTitle, List<OntologyProperty> colsMeta,
                                               String prop, String fieldLabel) {
        if (StringUtils.isBlank(prop) || colsMeta == null) {
            return null;
        }
        OntologyProperty target = colsMeta.stream()
                .filter(p -> p != null && prop.equals(p.getName()))
                .findFirst().orElse(null);
        if (target == null) {
            return null;
        }
        OntologyType type = target.parseOntologyType();
        if (type == OntologyType.DATE || type == OntologyType.TIMESTAMP) {
            return null;
        }
        return "图层'" + layerTitle + "'的" + fieldLabel + "属性'" + prop + "'是 " + type.getLiteria()
                + " 类型，必须是日期或时间戳类型（甘特图按它定位时间条，其它类型无法解析成时间）";
    }

    /**
     * XStream 反序列化不跑构造器与字段初值：缺失时回填初值，
     * 否则多态字段会让表单 impl 选择器拿到 null、列表字段取数直接 NPE。
     */
    private Object readResolve() {
        if (this.eventType == null) {
            this.eventType = new TimeRangeEventType();
        }
        if (this.eventColor == null) {
            this.eventColor = new DefaultEventColor();
        }
        if (this.hoverProperties == null) {
            this.hoverProperties = new ArrayList<>();
        }
        return this;
    }

    @TISExtension
    public static class DescriptorImpl
            extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<GanttLayer> {

        public DescriptorImpl() {
            super();
            // 候选值：当前 Module 中「对象集合定义」型的变量名（ExternalInput 型没有查询语义）
            this.registerSelectOptions(KEY_DATA_SOURCE_VAR,
                    WidgetOptionHelper.getObjectSetSourceVariableOptions());

            // === 级联属性字段：初始为空（未选 dataSourceVar 时无候选）===
            // 必须注册：SELECTABLE 字段未注册会让 DescriptorsJSON.getSelectOptions 直接抛异常，
            // 整张表单打不开（先例 TimelineLayer.timestampField）。
            this.registerSelectOptions(KEY_LABEL_PROP, Collections::emptyList);
            this.registerSelectOptions(KEY_GROUP_BY_PROPERTY, Collections::emptyList);

            // === 级联管道：dataSourceVar 变化 → 六个目标共用一次全量属性候选广播
            // （先例 TimelineLayer.dataSourceVar 四目标；两段路径 "eventType.xxx" 穿多态子表单，
            // 先例 timeline 的 titleMode.titleProperty；'[]' 逐行回填 hoverProperties）===
            this.valueChangePipe(KEY_DATA_SOURCE_VAR, //
                            KEY_LABEL_PROP, //
                            KEY_EVENT_TYPE + "." + TimeRangeEventType.KEY_START_PROP, //
                            KEY_EVENT_TYPE + "." + TimeRangeEventType.KEY_END_PROP, //
                            KEY_EVENT_TYPE + "." + DiscreteEventType.KEY_TIMESTAMP_PROP, //
                            KEY_GROUP_BY_PROPERTY, //
                            KEY_HOVER_PROPERTIES + "[]." + HoverProperty.KEY_PROPERTY) //
                    .render((pluginMeta, params) -> {
                        String selectedVar = params.getString(KEY_DATA_SOURCE_VAR);
                        if (selectedVar == null) {
                            return Collections.emptyList();
                        }
                        return WidgetOptionHelper.getObjectPropertyOptions(
                                selectedVar, OntologyPluginMeta.createPluginMeta(pluginMeta));
                    }) //
                    // 时间属性逐字段覆盖：只列 DATE/TIMESTAMP 型候选（甘特条按它们定位时间，
                    // 非时间类型前端归一必然失败；先例 TimelineLayer 的 timestampField 覆盖）
                    .render(KEY_EVENT_TYPE + "." + TimeRangeEventType.KEY_START_PROP, (pluginMeta, params) -> {
                        String selectedVar = params.getString(KEY_DATA_SOURCE_VAR);
                        if (selectedVar == null) {
                            return Collections.emptyList();
                        }
                        return WidgetOptionHelper.getTimePropertyOptions(
                                selectedVar, OntologyPluginMeta.createPluginMeta(pluginMeta));
                    }) //
                    .render(KEY_EVENT_TYPE + "." + TimeRangeEventType.KEY_END_PROP, (pluginMeta, params) -> {
                        String selectedVar = params.getString(KEY_DATA_SOURCE_VAR);
                        if (selectedVar == null) {
                            return Collections.emptyList();
                        }
                        return WidgetOptionHelper.getTimePropertyOptions(
                                selectedVar, OntologyPluginMeta.createPluginMeta(pluginMeta));
                    }) //
                    .render(KEY_EVENT_TYPE + "." + DiscreteEventType.KEY_TIMESTAMP_PROP, (pluginMeta, params) -> {
                        String selectedVar = params.getString(KEY_DATA_SOURCE_VAR);
                        if (selectedVar == null) {
                            return Collections.emptyList();
                        }
                        return WidgetOptionHelper.getTimePropertyOptions(
                                selectedVar, OntologyPluginMeta.createPluginMeta(pluginMeta));
                    });

            // 候选值：当前 Module 中全量 OBJECT_SET 变量（外部写入型正是「接收选中项」的典型用法）
            this.registerSelectOptions(KEY_SELECTION_VAR,
                    WidgetOptionHelper.getObjectSetVariableOptions());
        }

        @Override
        public String getDisplayName() {
            return "Gantt Layer";
        }

        @Override
        public String shortComment() {
            return "甘特图层";
        }

        /**
         * 保存期校验：按 eventType 实现对时间属性做时间型类型校验；
         * {@code noEndMode = USE_FALLBACK} 时 {@code fallbackEndVar} 必填。
         *
         * <p>宽跳过口径同 {@code TimelineLayer.validateMultiDescribleElement}：数据源变量被删/类型不符时
         * 不在这里拦（取数期会报），保存期越权拦截会把无关编辑也堵死。
         */
        @Override
        protected boolean validateMultiDescribleElement(IControlMsgHandler msgHandler, Context context,
                                                        PostFormVals postFormVals) {
            GanttLayer layer = postFormVals.newInstance();
            if (StringUtils.isBlank(layer.dataSourceVar)) {
                return true;
            }
            WorkshopVariable variable = WorkshopVariable.loadDetail(layer.dataSourceVar);
            if (!(variable instanceof ObjectSetVariable objSetVar)) {
                return true;
            }

            AbstractGanttEventType eventType = layer.eventType;
            if (eventType instanceof TimeRangeEventType timeRange) {
                for (String prop : new String[]{timeRange.startProp, timeRange.endProp}) {
                    String violation = GanttLayer.temporalPropViolation(
                            layer.title, objSetVar.getColsMeta(), prop, "时间");
                    if (violation != null) {
                        msgHandler.addFieldError(context,
                                prop != null && prop.equals(timeRange.startProp)
                                        ? TimeRangeEventType.KEY_START_PROP : TimeRangeEventType.KEY_END_PROP,
                                violation);
                        return false;
                    }
                }
                if (timeRange.noEndMode == TimeRangeEventType.NoEndTimeMode.USE_FALLBACK
                        && StringUtils.isBlank(timeRange.fallbackEndVar)) {
                    msgHandler.addFieldError(context, TimeRangeEventType.KEY_FALLBACK_END_VAR,
                            "无结束时间处理方式为「补齐」时，必须选择后备时间戳变量");
                    return false;
                }
            } else if (eventType instanceof DiscreteEventType discrete) {
                String violation = GanttLayer.temporalPropViolation(
                        layer.title, objSetVar.getColsMeta(), discrete.timestampProp, "时刻");
                if (violation != null) {
                    msgHandler.addFieldError(context, DiscreteEventType.KEY_TIMESTAMP_PROP, violation);
                    return false;
                }
            }
            return true;
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // width 是百分比；eventType 多态字段不进表格列（先例 ChartLayer.colsConfig 不放 layerType）
            return Lists.newArrayList(
                    new ColConfig("title", 25).setClickable(),
                    new ColConfig(KEY_DATA_SOURCE_VAR, 30),
                    new ColConfig(KEY_GROUP_BY_PROPERTY, 20),
                    new ColConfig(KEY_SELECTION_VAR, 25));
        }

        @Override
        public int maxHeight() {
            return 300;
        }
    }
}
