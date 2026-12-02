package com.qlangtech.tis.plugin.ontology.workshop.widget.impl;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.impl.objtype.FilterOperator;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectSetRowQuery;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeBinding;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.EventDisplayProperty;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.PropertyTitleMode;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.TimelineLayer;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.RelevantFieldsContextAttrValMap;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * P0 Widget：时间线（Timeline）
 *
 * <p>多条<b>图层</b>（{@link TimelineLayer}，每层 = 一份对象集合数据源 + 一个时间戳属性）
 * 的事件合并渲染在同一条时间轴上，按时间排序的事件卡片流。
 *
 * <h3>数据契约（对标 Palantir Timeline）</h3>
 * 每层消费一个「对象集合定义」型变量 + 该对象类型上的一个日期/时间戳属性
 * （「select the date or timestamp property to be used for visualizing and ordering
 * the objects」）。事件标题（对象标题 / 属性值 / 自定义文本）、展示属性、配色均在
 * 图层上配置；<b>不再</b>要求行数据自带 {@code timestamp / content / color} 等
 * 魔法列名 —— 旧实现靠那个隐式契约硬撑渲染，现已废弃。
 *
 * <h3>取数</h3>
 * 服务端 {@code get_data} 逐层执行查询：静态条件由 {@code ObjectSetVariable} 内部施加，
 * 层内按 {@code timestampField} DB 侧排序（{@link EventOrder} 决定方向），中继条件由前端
 * 按 {@code filtersByLayer}（键 = 图层标题）随请求上送。响应按层分组回<b>整行</b>：
 * 事件拼装在前端做（配置驱动渲染），且「选中写回」（{@code selectionVar}）需要行引用。
 *
 * <p><a href="https://gitee.com/qlangtech/palantir-study/blob/master/foundry/workshop/detail/04-widgets/widgets-timeline.md">...</a>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/12
 */
public class TimelineWidget extends WorkshopWidget {

    public static final String KEY_LAYERS = "layers";
    public static final String KEY_EVENT_ORDER = "eventOrder";
    public static final String KEY_SHOW_LEGEND = "showLegend";
    public static final String KEY_MAX_EVENTS = "maxEvents";

    /**
     * {@code maxEvents} 的默认值。
     */
    public static final int DEFAULT_MAX_EVENTS = 50;

    /**
     * {@code maxEvents} 的硬顶。与 {@code ObjectSetRowQuery.DEFAULT_MAX_ROWS} 对齐：
     * 再大就退回「把整个对象集搬进浏览器」的旧形态，违背「数据库侧截取」的初衷。
     */
    public static final int MAX_EVENTS_LIMIT = 500;

    /**
     * 时间线图层列表 —— 一个图层 = 一份数据输入 + 一条按时间属性排序的事件流，
     * 多层合并渲染在同一条时间轴上（对标 Palantir 的 <i>Timeline layers</i>）。
     *
     * <p><b>默认值有两处，缺一不可</b>：表单初值走 {@code TimelineWidget.json} 的
     * {@code eventOrder.dftVal} 等同款机制（见 {@code ChartXYWidget} 的字段注释）；
     * Java 初值只对代码里 new 出来的实例生效，XStream 反序列化由 {@link #readResolve()}
     * 回填同一个值。
     */
    @FormField(ordinal = 10, desClazz = TimelineLayer.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN, validate = {Validator.require})
    public List<TimelineLayer> layers = new ArrayList<>();

    /**
     * 事件排序方向 —— 层内 DB 侧 {@code ORDER BY timestampField}，跨层由前端按
     * 时间戳归一后重排（服务端只保证层内有序）。
     */
    @FormField(ordinal = 11, type = FormFieldType.ENUM)
    public EventOrder eventOrder = EventOrder.NEWEST_FIRST;

    /**
     * 是否显示图例条（每层一个色点 + 标题，点击可切换图层显隐）—— 纯前端渲染开关，
     * 不进 {@code get_data} 白名单（先例 {@code ChartXYWidget} 的 {@code showLegend}）。
     */
    @FormField(ordinal = 12, type = FormFieldType.ENUM)
    public Boolean showLegend = Boolean.TRUE;

    /**
     * 每个图层单次最多取回多少条事件。取数在服务端的 {@code get_data} 里按这个上限切页
     * （{@code ObjectSetRowQuery.createCriteria} 的 maxRows → SQL LIMIT），排序也交给 SQL
     * 在<b>整个</b>对象集上完成 —— 层内先 {@code ORDER BY timestampField} 再 LIMIT，
     * 截到的是时间上最近（{@code NEWEST_FIRST}）或最旧（{@code OLDEST_FIRST}）的 N 条，
     * 而不是「取一批回来再在浏览器里截」。
     *
     * <p>用 {@code Integer} 包装类型而非 {@code int}：XStream 反序列化不走构造器也不执行字段初值，
     * 存量落盘 XML 里没有这个元素时 {@code int} 会得到 0（静默变成「一条都取不到」），
     * {@code Integer} 至少能在这里看出是「没配」，由 {@link #resolveMaxEvents()} 兜底。
     * 范式先例 {@code ObjectListWidget#maxObjects}。
     */
    @FormField(type = FormFieldType.INT_NUMBER, ordinal = 13, validate = {Validator.integer})
    public Integer maxEvents = DEFAULT_MAX_EVENTS;

    /**
     * 生效的条数上限：null / 小于 1 → {@link #DEFAULT_MAX_EVENTS}，超过 {@link #MAX_EVENTS_LIMIT}
     * 则饱和（夹取而非抛，同 {@code ObjectSetRowQuery#clampMaxRows} 的口径）。
     */
    public int resolveMaxEvents() {
        if (this.maxEvents == null || this.maxEvents < 1) {
            return DEFAULT_MAX_EVENTS;
        }
        return Math.min(this.maxEvents, MAX_EVENTS_LIMIT);
    }

    /**
     * 事件在时间轴上的排列方向。
     */
    public enum EventOrder implements DescriptorUseableShortComment {
        NEWEST_FIRST("最新在前"),
        OLDEST_FIRST("最旧在前");

        private final String comment;

        EventOrder(String comment) {
            this.comment = comment;
        }

        @Override
        public String shortComment() {
            return comment;
        }
    }

    /**
     * XStream 反序列化不走构造器与字段初值：空值回填初值。
     * （新装数据本来不会缺，但 {@code parseDescribable} 走 {@code clazz.newInstance()}
     * 与绕过表单的直调仍可能拿到 null —— 薄防御，先例 {@code ChartXYWidget#readResolve}）
     */
    private Object readResolve() {
        if (this.eventOrder == null) {
            this.eventOrder = EventOrder.NEWEST_FIRST;
        }
        if (this.showLegend == null) {
            this.showLegend = Boolean.TRUE;
        }
        return this;
    }

    @TISExtension
    public static class DescriptorImpl extends BaseWidgetDescriptor<IWorkshopWidget> {

        /**
         * 运行时中继过滤条件的<b>请求参数</b>（不是表单字段），发在 query string 里：
         * {@code {"图层标题": [{"property","operator","value"}]}}。
         *
         * <p>协议与 {@code ChartXYWidget.KEY_FILTERS_BY_LAYER} 一致：过滤值只存在于浏览器
         * 内存，必须由前端按图层算好、随 {@code get_data} 一起上送；只送<b>中继</b>条件，
         * 静态条件由 {@code ObjectSetVariable} 内部施加，重复送会得到双份谓词。
         */
        public static final String KEY_FILTERS_BY_LAYER = "filtersByLayer";

        public static final String METHOD_GET_DATA = "get_data";

        @Override
        public String getDisplayName() {
            return "Timeline";
        }

        @Override
        public WorkShopWidgetType getWidgetType() {
            return WorkShopWidgetType.TIMELINE;
        }

        /**
         * 服务端取数：逐层执行（每层各自 load 变量、组装 targetCols、DB 侧排序、施加中继条件），
         * 响应按层分组回整行。聚合在服务端没有意义（时间线不做聚合），故不设独立 Processor 类。
         *
         * <p>旧的顶层 {@code dataSourceVar}（含 TIME_SERIES_SET 前端值通道分支）已随多图层
         * 改造删除：Palantir Timeline 只吃 object set（每层单一对象类型），时间序列的可视化
         * 属于 chart-xy 的领域。
         */
        @Override
        public void httpProcess(IControlMsgHandler paramGetter, IPluginContext pluginContext, Context context) throws Exception {
            String methodType = paramGetter.getString("type");
            if (!METHOD_GET_DATA.equals(methodType)) {
                throw new IllegalStateException("illegal methodType:" + methodType);
            }
            JSONObject postContent = pluginContext.getJSONPostContent();
            // ⚠️ 白名单是唯一决定字段能不能被读到的开关：漏掉 layers，widget.layers 恒为 null
            // 且不报错。嵌套的 timestampField / titleMode / eventColor 由 createDescribable
            // 递归解析，不必逐一列出。eventOrder 必须列（服务端排序要读它）；showLegend 纯
            // 前端渲染开关不列。
            RelevantFieldsContextAttrValMap<TimelineWidget> attrs
                    = RelevantFieldsContextAttrValMap.createRelevantFieldsContext(paramGetter, context, postContent,
                    new RelevantFieldsContextAttrValMap.RelevantFieldKeys(KEY_LAYERS) {
                        @Override
                        protected List<String> toFieldValiateRelevantKeysCreator(Descriptor descriptor) {
                            return List.of(KEY_LAYERS, KEY_EVENT_ORDER, KEY_MAX_EVENTS, FIELD_CONDITIONAL_VISIBILITY);
                        }
                    });
            if (!attrs.validate().isValid()) {
                return;
            }
            TimelineWidget widget = attrs.createPluginInstance();
            if (widget.layers == null || widget.layers.isEmpty()) {
                throw new IllegalStateException("Timeline widget layers can not be empty");
            }

            String filtersJson = paramGetter.getString(KEY_FILTERS_BY_LAYER);
            JSONObject filtersByLayer = StringUtils.isBlank(filtersJson)
                    ? new JSONObject() : JSONObject.parseObject(filtersJson);

            JSONArray layerResults = new JSONArray();
            for (TimelineLayer layer : widget.layers) {
                layerResults.add(fetchLayer(widget, layer, filtersByLayer));
            }
            JSONObject biz = new JSONObject();
            biz.put("layers", layerResults);
            paramGetter.setBizResult(context, biz);
        }

        /**
         * 单层取数。列集合 = timestampField ∪ titleProperty ∪ displayProperties[].property
         * （这些列都来自 widget 配置、经级联候选约束过，属可信来源；主键由
         * {@code createCriteria} 单独补进）。排序列必须在 targetCols 白名单里
         * （{@code DataSourceQueryCriteria#setOrderBy} 的防注入边界），timestampField
         * 恒在集合内。
         */
        private static JSONObject fetchLayer(TimelineWidget widget, TimelineLayer layer,
                                             JSONObject filtersByLayer) {
            if (layer == null) {
                throw new IllegalStateException("Timeline layer can not be null");
            }
            if (StringUtils.isBlank(layer.dataSourceVar)) {
                throw new IllegalStateException("Timeline layer '" + layer.title + "' dataSourceVar can not be blank");
            }
            if (StringUtils.isBlank(layer.timestampField)) {
                throw new IllegalStateException("Timeline layer '" + layer.title + "' timestampField can not be blank");
            }

            WorkshopVariable variable = WorkshopVariable.loadDetail(layer.dataSourceVar);
            if (!(variable instanceof ObjectSetVariable objSetVar)) {
                throw new IllegalStateException("Timeline layer '" + layer.title + "' dataSourceVar:'"
                        + layer.dataSourceVar + "' is not an object set variable");
            }

            // 运行期兜底：timestampField 必须是时间型属性（DATE/TIMESTAMP）。保存期
            // validateAll 已拦，这里兜住绕过表单直调与「属性事后改型」——时间轴按它
            // 定位与排序，非时间类型前端归一时间戳必然失败。判据与文案与保存期共用
            // 同一谓词，范式照 checkTemporalX。
            String typeViolation = TimelineLayer.timestampFieldTypeViolation(
                    layer.title, objSetVar.getColsMeta(), layer.timestampField);
            if (typeViolation != null) {
                throw new IllegalStateException(typeViolation);
            }

            Set<String> targetCols = new LinkedHashSet<>();
            targetCols.add(layer.timestampField);
            // 标题属性已下沉到 PropertyTitleMode 子类（titleMode 多态）：仅该 impl 时才需要取列
            if (layer.titleMode instanceof PropertyTitleMode propertyTitle
                    && StringUtils.isNotBlank(propertyTitle.titleProperty)) {
                targetCols.add(propertyTitle.titleProperty);
            }
            if (layer.displayProperties != null) {
                for (EventDisplayProperty dp : layer.displayProperties) {
                    if (dp != null && StringUtils.isNotBlank(dp.property)) {
                        targetCols.add(dp.property);
                    }
                }
            }

            // ⚠️ 行数上限在数据库侧生效（createCriteria 的 maxRows → SQL LIMIT），
            // 且与 setOrderBy 同一条 criteria：层内先 ORDER BY 再 LIMIT，
            // 截到的是时间上最近/最旧的 N 条 —— 不要挪到前端截
            ObjectTypeBinding.DataSourceQueryCriteria criteria
                    = ObjectSetRowQuery.createCriteria(new ArrayList<>(targetCols), objSetVar.getIdentityPropName(),
                    widget.resolveMaxEvents());
            // DB 侧排序：默认 NEWEST_FIRST（降序），OLDEST_FIRST 升序
            criteria.setOrderBy(layer.timestampField,
                    widget.eventOrder == TimelineWidget.EventOrder.OLDEST_FIRST);

            applyLayerRelayedFilters(layer, objSetVar, criteria, filtersByLayer);

            List<RowMap> rows = objSetVar.executeQuery(criteria);

            JSONObject layerResult = new JSONObject();
            layerResult.put("title", layer.title);
            // 前端标题三态里的 OBJECT_TITLE 需要行里的主键列名，后端明示下发（前端不猜）
            layerResult.put("identityProp", objSetVar.getIdentityPropName());
            layerResult.put("rows", rows);
            layerResult.put("truncated", rows.size() >= widget.resolveMaxEvents());
            return layerResult;
        }

        /**
         * 施加本层的中继条件（{@code filtersByLayer} 以图层标题为键）。属性名来自 HTTP 请求，
         * 白名单由 {@code ObjectSetVariable#applyRuntimeFilters} 把守（不存在的属性直接抛），
         * 这里不要自己调 {@code criteria.addFilter/addFilterCol}。
         */
        private static void applyLayerRelayedFilters(TimelineLayer layer, ObjectSetVariable objSetVar,
                                                     ObjectTypeBinding.DataSourceQueryCriteria criteria,
                                                     JSONObject filtersByLayer) {
            JSONArray layerFilters = filtersByLayer == null ? null : filtersByLayer.getJSONArray(layer.title);
            if (layerFilters == null || layerFilters.isEmpty()) {
                return;
            }
            List<ObjectTypeBinding.FilterCriterion> runtime = new ArrayList<>(layerFilters.size());
            for (int i = 0; i < layerFilters.size(); i++) {
                JSONObject filter = layerFilters.getJSONObject(i);
                String property = filter == null ? null : filter.getString("property");
                if (StringUtils.isBlank(property)) {
                    throw new IllegalArgumentException("Timeline layer '" + layer.title
                            + "' filter property can not be blank, index:" + i);
                }
                try {
                    runtime.add(new ObjectTypeBinding.FilterCriterion(
                            property, FilterOperator.parse(filter.getString("operator")), filter.get("value")));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Timeline layer '" + layer.title + "' filter[" + i + "] "
                            + e.getMessage() + ", filters:" + layerFilters, e);
                }
            }
            objSetVar.applyRuntimeFilters(criteria, runtime);
        }
    }
}
