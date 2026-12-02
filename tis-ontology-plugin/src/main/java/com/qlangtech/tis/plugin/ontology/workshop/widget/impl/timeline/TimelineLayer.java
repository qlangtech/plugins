package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline;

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
import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 时间线图层配置（Timeline Layer）
 *
 * <p>一个图层 = <b>一份数据源（对象集合变量）+ 一条按时间属性排序的事件流</b>，
 * 多层合并渲染在同一条时间轴上。对标 Palantir Timeline 的 <i>Timeline layers</i>
 * （「Multiple timeline layers can be used to aggregate temporal data across multiple
 * object types as events on a single timeline widget」——每层只能是单一对象类型）。
 *
 * <h3>为什么 dataSourceVar 扁平在本类而不是多态子表单</h3>
 * {@code timestampField} / {@code titleProperty} 的候选属性要随数据源变量级联
 * （{@code ValueChangePipe} 要求 primary 必须是<b>同 descriptor 的普通非 Describable
 * 字段</b>），字段埋进子表单里级联就永远取不到。先例 {@code ChartLayer#dataSourceVar}，
 * 论证原文见其 javadoc「为什么是扁平字段而不是多态子表单」。
 *
 * <h3>为什么数据源只列「对象集合定义」型变量</h3>
 * 图层要经 {@code get_data} 服务端取行，ExternalInput 型变量没有查询语义（选中后会在
 * {@code ObjectSetVariable.resolveDataSourceBinding} 抛 illegal type）。写回载体请配
 * {@link #selectionVar}（那边的候选全量放开）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public class TimelineLayer implements Describable<TimelineLayer>, Serializable, IPluginStore.MultiDescribleElement {

    private static final long serialVersionUID = 1L;

    /**
     * 图层标题 —— <b>仅供构建者</b>在多图层配置中组织与识别用（图例条上也显示它）。
     * 同时是 {@code filtersByLayer} 请求参数的配对键（前端按层上送中继条件时以此为键）。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String title;

    public static final String KEY_DATA_SOURCE_VAR = "dataSourceVar";
    public static final String KEY_TIMESTAMP_FIELD = "timestampField";
    public static final String KEY_TITLE_MODE = "titleMode";
    public static final String KEY_TITLE_PROPERTY = "titleProperty";
    public static final String KEY_CUSTOM_TITLE = "customTitle";
    public static final String KEY_DISPLAY_PROPERTIES = "displayProperties";
    public static final String KEY_EVENT_COLOR = "eventColor";
    public static final String KEY_SELECTION_VAR = "selectionVar";
    public static final String KEY_TIME_FORMAT = "timeFormat";

    /**
     * 数据输入来源 —— 本图层的事件从哪个<b>对象集合定义</b>型变量来。
     *
     * <p>级联管道的 primary：它一变，{@link #timestampField}、{@link #titleProperty} 与
     * {@link #displayProperties} 每行的 {@code property} 候选同步刷新。扁平在 layer 上
     * 正是为了这个（见类注释），不要下沉子表单。
     */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String dataSourceVar;

    /**
     * 时间戳属性 —— 事件在时间轴上的<b>定位与排序依据</b>（对标 Palantir 的
     * <i>Date / timestamp property</i>：「select the date or timestamp property to be
     * used for visualizing and ordering the objects」）。
     *
     * <p>候选随 {@link #dataSourceVar} 级联（见 {@code DescriptorImpl}）。取数期把它声明进
     * {@code targetCols} 并作为 {@code criteria.setOrderBy} 的排序列（该列必须已在
     * targetCols 白名单里，见 {@code ObjectTypeBinding.DataSourceQueryCriteria#setOrderBy}）。
     */
    @FormField(ordinal = 2, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String timestampField;

    /**
     * 事件标题的取值方式（对标 Palantir 的 <i>Event title</i> 三选一）。
     *
     * <p>三个来源字段（{@link #titleProperty} / {@link #customTitle}）平铺共存、没有
     * 表单级显隐联动（先例 {@code ChartLayer#xAxisProperty} 与 {@code xAxisBucketing}），
     * <b>渲染端必须严格按本字段取值、忽略另两个</b>，否则三个来源会互相覆盖出乱码标题。
     */
    @FormField(ordinal = 3, type = FormFieldType.ENUM)
    public EventTitleMode titleMode = EventTitleMode.OBJECT_TITLE;

    /**
     * 标题属性 —— {@code titleMode = PROPERTY} 时事件标题取行里该属性的值；
     * 其余 mode 下<b>忽略</b>。候选随 {@link #dataSourceVar} 级联。
     */
    @FormField(ordinal = 4, type = FormFieldType.SELECTABLE)
    public String titleProperty;

    /**
     * 自定义标题文本 —— {@code titleMode = CUSTOM} 时本图层全部事件显示这段固定文案；
     * 其余 mode 下忽略。
     */
    @FormField(ordinal = 5, type = FormFieldType.INPUTTEXT)
    public String customTitle;

    /**
     * 事件展示属性列表 —— 卡片上逐行「属性名: 值」展示的属性（对标 Palantir 的
     * <i>Event properties → Specific properties</i>）。不配 = 只展示标题与时间戳。
     *
     * <p>行内 {@code property} 候选随 {@link #dataSourceVar} 级联（{@code []} 逐行回填，
     * 见 {@code DescriptorImpl} 的级联声明）。
     */
    @FormField(ordinal = 6, desClazz = EventDisplayProperty.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<EventDisplayProperty> displayProperties = new ArrayList<>();

    /**
     * 事件配色（Default / Static 两态多态；Dynamic 条件格式留待后续，见
     * {@link AbstractEventColor} 的 javadoc）。表单初值走
     * {@code TimelineLayer.json} 的 {@code eventColor.dftVal = "Default"}
     * （displayName 逐字匹配），这里的 Java 初值只对代码里 new 出来的实例生效。
     */
    @FormField(ordinal = 7, validate = {Validator.require})
    public AbstractEventColor eventColor = new DefaultEventColor();

    /**
     * 选中写回变量 —— 点击本图层的事件卡片后，把该事件对象<b>整行</b>写入这个
     * OBJECT_SET 变量（对标 Palantir 的 <i>Selection → Active object</i>：
     * 「outputs an object set of the currently selected object」）。
     *
     * <p>候选放开为全量 OBJECT_SET（含 ExternalInput 外部写入型）——「接收选中项」正是
     * 外部输入型的典型用法，先例 {@code ObjectListWidget#activeObjectVar}。
     *
     * <p><b>留空是合法状态</b>，表示不启用选中写回，故不挂 {@code Validator.require}
     * （Palantir 该选项本身也是 Optional）。字段名 {@code *Var} 结尾是本包变量绑定字段的
     * 命名约定，变量删除引用扫描器（VariableReferenceScanner）按该约定自动识别。
     */
    @FormField(ordinal = 8, type = FormFieldType.SELECTABLE)
    public String selectionVar;

    /**
     * 事件时间的显示格式 —— 前端把行内时间戳按此格式渲染（默认「日期时间（2026-09-23 14:30）」，
     * 取代旧的英文 medium 格式）。各常量的括号示例即实际显示效果，前端按常量名映射到
     * 具体的格式串（映射表在 {@code timeline.component.ts} 的 {@code TIME_FORMAT_PIPE_MAP}）。
     */
    @FormField(ordinal = 9, type = FormFieldType.ENUM)
    public EventTimeFormat timeFormat = EventTimeFormat.DATETIME_MINUTE;

    @Override
    public String identityValue() {
        return this.title;
    }

    /**
     * {@link #timestampField} 的类型校验谓词：必须是时间相关类型（{@link OntologyType#DATE} /
     * {@link OntologyType#TIMESTAMP}），否则返回可直接展示给用户的错误描述，合法返回 {@code null}。
     *
     * <p>判据与文案范式照抄 {@code AggregationPushdownPlanner#checkTemporalX}。三个消费方共用
     * 本谓词：保存期 {@code validateAll}（红字挂 timestampField）、取数期 {@code fetchLayer}
     * （兜住绕过表单直调与属性事后改型）、单测（Mockito 直构 {@link OntologyProperty} 三分支）。
     *
     * <p>属性不在清单里时返回 {@code null}：属性被删/改名是另一个错误域（级联候选会把它
     * 挤掉），这里不越权拦截。
     */
    public static String timestampFieldTypeViolation(String layerTitle, List<OntologyProperty> colsMeta,
                                                     String timestampField) {
        if (StringUtils.isBlank(timestampField) || colsMeta == null) {
            return null;
        }
        OntologyProperty target = colsMeta.stream()
                .filter(p -> p != null && timestampField.equals(p.getName()))
                .findFirst().orElse(null);
        if (target == null) {
            return null;
        }
        OntologyType type = target.parseOntologyType();
        if (type == OntologyType.DATE || type == OntologyType.TIMESTAMP) {
            return null;
        }
        return "图层'" + layerTitle + "'的时间戳属性'" + timestampField + "'是 " + type.getLiteria()
                + " 类型，必须是日期或时间戳类型（时间轴按它定位与排序，其它类型无法解析成时间）";
    }

    /**
     * 事件时间的显示格式。
     */
    public enum EventTimeFormat implements DescriptorUseableShortComment {
        DATE("日期（2026-09-23）"),
        DATETIME_MINUTE("日期时间（2026-09-23 14:30）"),
        DATETIME_SECOND("日期时间（2026-09-23 14:30:25）"),
        TIME_ONLY("仅时间（14:30:25）"),
        MONTH_DAY_TIME("月日时间（09-23 14:30）");

        private final String comment;

        EventTimeFormat(String comment) {
            this.comment = comment;
        }

        @Override
        public String shortComment() {
            return comment;
        }
    }

    /**
     * XStream 反序列化不跑构造器与字段初值：缺失时回填初值，
     * 否则多态字段会让表单 impl 选择器拿到 null、列表字段取数直接 NPE。
     * （先例 {@code ChartLayer#readResolve}）
     */
    private Object readResolve() {
        if (this.titleMode == null) {
            this.titleMode = EventTitleMode.OBJECT_TITLE;
        }
        if (this.displayProperties == null) {
            this.displayProperties = new ArrayList<>();
        }
        if (this.eventColor == null) {
            this.eventColor = new DefaultEventColor();
        }
        return this;
    }

    /**
     * 事件标题的取值方式。
     */
    public enum EventTitleMode implements DescriptorUseableShortComment {
        OBJECT_TITLE("对象标题"),
        PROPERTY("属性值"),
        CUSTOM("自定义文本");

        private final String comment;

        EventTitleMode(String comment) {
            this.comment = comment;
        }

        @Override
        public String shortComment() {
            return comment;
        }
    }

    @TISExtension
    public static class DescriptorImpl
            extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<TimelineLayer> {

        public DescriptorImpl() {
            super();
            // 候选值：当前 Module 中「对象集合定义」型的变量名（ExternalInput 型没有查询语义）
            // 先例：ChartLayer.dataSourceVar / ObjectListWidget.objectSetVar 注册的是同一个供给方
            this.registerSelectOptions(KEY_DATA_SOURCE_VAR,
                    WidgetOptionHelper.getObjectSetSourceVariableOptions());

            // === 级联属性字段：初始为空（未选 dataSourceVar 时无候选）===
            // 必须注册：SELECTABLE 字段未注册会让 DescriptorsJSON.getSelectOptions 直接抛异常，
            // 整张表单打不开。先例 ChartLayer.xAxisProperty。
            this.registerSelectOptions(KEY_TIMESTAMP_FIELD, Collections::emptyList);
            this.registerSelectOptions(KEY_TITLE_PROPERTY, Collections::emptyList);

            // 同一个 fromField 驱动三个目标（候选完全相同，共用一次广播 render，
            // ValueChangePipe 对广播只调用一次；先例 ChartLayer 的三目标级联）：
            //   ① timestampField                      —— 事件定位/排序的时间属性（同层普通字段）
            //   ② titleProperty                       —— titleMode=PROPERTY 时的标题属性
            //   ③ displayProperties[].property        —— 每一行的展示属性
            //      （'[]' 表示逐行回填，解析点只在前端 item-prop-val.component.ts#propValChange）
            // timestampField 随后用 render(toField, fn) 逐字段覆盖（先例 ChartLayer.java:202-208
            // 注释明言的扩展点）：时间轴字段只能选 DATE/TIMESTAMP 属性（选了数值/字符串属性，
            // 前端归一时间戳必然失败），故下拉只列时间型候选；标题属性与展示属性保持全量。
            this.valueChangePipe(KEY_DATA_SOURCE_VAR, //
                            KEY_TIMESTAMP_FIELD, //
                            KEY_TITLE_PROPERTY, //
                            KEY_DISPLAY_PROPERTIES + "[]." + EventDisplayProperty.KEY_PROPERTY) //
                    .render((pluginMeta, params) -> {
                        String selectedVar = params.getString(KEY_DATA_SOURCE_VAR);
                        if (selectedVar == null) {
                            return Collections.emptyList();
                        }
                        return WidgetOptionHelper.getObjectPropertyOptions(
                                selectedVar, OntologyPluginMeta.createPluginMeta(pluginMeta));
                    }) //
                    .render(KEY_TIMESTAMP_FIELD, (pluginMeta, params) -> {
                        String selectedVar = params.getString(KEY_DATA_SOURCE_VAR);
                        if (selectedVar == null) {
                            return Collections.emptyList();
                        }
                        return WidgetOptionHelper.getTimePropertyOptions(
                                selectedVar, OntologyPluginMeta.createPluginMeta(pluginMeta));
                    });

            // 候选值：当前 Module 中全量 OBJECT_SET 变量（外部写入型正是「接收选中项」的典型用法）
            // 先例：ObjectListWidget.activeObjectVar
            this.registerSelectOptions(KEY_SELECTION_VAR,
                    WidgetOptionHelper.getObjectSetVariableOptions());
        }

        @Override
        public String getDisplayName() {
            return "Timeline Layer";
        }

        @Override
        public String shortComment() {
            return "时间线图层";
        }

        /**
         * 保存期校验 {@link TimelineLayer#timestampField} 必须是时间相关类型
         * （{@code DATE} / {@code TIMESTAMP}）。
         *
         * <p>候选侧已经只列时间型属性（级联 render 的逐字段覆盖），本道拦截的是
         * 绕过下拉的写入路径（AI 生成、旧数据在属性改型后重存）。类型错配的判据
         * 与文案由 {@link TimelineLayer#timestampFieldTypeViolation} 提供（与取数期
         * {@code fetchLayer} 的兜底共用同一谓词）。
         *
         * <p>宽跳过口径：数据源变量被删/类型不符/取不到 schema 时<b>不</b>在这里拦 ——
         * 那些是数据源绑定自己的错误域（取数期 {@code loadDetail} 会报），保存期
         * 越权拦截会把「改个标题」这种无关编辑也堵死。先例 {@code Range4TimeStamp}
         * （嵌套 Describable 自带 validateAll，红字挂到具体字段）。
         */
        @Override
        protected boolean validateAll(IControlMsgHandler msgHandler, Context context,
                                      PostFormVals postFormVals) {
            TimelineLayer layer = postFormVals.newInstance();
            if (StringUtils.isBlank(layer.dataSourceVar) || StringUtils.isBlank(layer.timestampField)) {
                // 必填校验已管空值，类型核对无对象
                return true;
            }
            try {
                WorkshopVariable variable = WorkshopVariable.loadDetail(layer.dataSourceVar);
                if (!(variable instanceof ObjectSetVariable objSetVar)) {
                    return true;
                }
                String violation = TimelineLayer.timestampFieldTypeViolation(
                        layer.title, objSetVar.getColsMeta(), layer.timestampField);
                if (violation != null) {
                    msgHandler.addFieldError(context, KEY_TIMESTAMP_FIELD, violation);
                    return false;
                }
            } catch (Exception e) {
                // 变量已删 / 数据源绑定不可解析：另一个错误域（取数期会报），不在类型校验里重复拦
            }
            return true;
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // width 是百分比（见前端 MultiChildViewDescriptor.colWidth）
            return Lists.newArrayList(
                    new ColConfig("title", 25).setClickable(),
                    new ColConfig(KEY_TIMESTAMP_FIELD, 30),
                    new ColConfig(KEY_TITLE_MODE, 20),
                    new ColConfig(KEY_SELECTION_VAR, 25));
        }

        @Override
        public int maxHeight() {
            return 300;
        }
    }
}
