/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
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
import com.qlangtech.tis.plugin.ontology.aggregation.TimeGranularity;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectSetRowQuery;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeBinding;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.AbstractGanttEventType;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.DiscreteEventType;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.GanttLayer;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.TimeRangeEventType;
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
 * P1 Widget：甘特图（Gantt Chart）
 * <a href="https://gitee.com/qlangtech/palantir-study/blob/master/foundry/workshop/detail/04-widgets/widgets-gantt-chart.md">...</a>
 * <p>
 * 对象集按「图层」组织：每层一份数据源 + 一种事件类型（区间 / 时刻点），多层合并渲染
 * 在同一张甘特图上（对标 Palantir Gantt Chart 的 <i>Data layers</i>）。取数在数据库端
 * 按层完成（每层标签 + 时间列 + 主键 + 行内排序），任务条的行布局（stacking）、
 * 行分组与排序、时间轴窗口、当前时间指示器由前端消费 widget 级选项完成。
 *
 * <h3>多图层改造（2026-12，对齐 Palantir Gantt Chart）</h3>
 * 改造前是单层四字段（objectSetVar/labelProp/startProp/endProp）+ 明细行直出。
 * 改造后 {@code layers} 为 type-13 多图层列表（元素 {@link GanttLayer}，范式照抄
 * TimelineLayer/TimelineWidget）：每层 {@code eventType} 二态多态
 * （TimeRange 含「无结束时间处理」三态 / Discrete 单时间戳）；取数按层回<b>整行</b>
 * （selectionVar 写回需要行引用）。存量单层配置无法无损迁移（层需要 title identity），
 * 旧字段由 {@code WorkshopWidgetStore} omitField 兜底，涉及存量甘特图需按图层重配。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/9
 */
public class GanttChartWidget extends WorkshopWidget {

    public static final String KEY_LAYERS = "layers";
    public static final String KEY_ROW_ORDERING = "rowOrdering";
    public static final String KEY_GRID_UNIT = "gridUnit";
    public static final String KEY_TIMELINE_START_VAR = "timelineStartVar";
    public static final String KEY_TIMELINE_END_VAR = "timelineEndVar";
    public static final String KEY_STACKING = "stacking";
    public static final String KEY_SHOW_CURRENT_TIME = "showCurrentTime";

    /**
     * 图层列表 —— 一个图层 = 一份数据输入 + 一种事件类型，多层合并渲染在同一张甘特图上。
     *
     * <p>刻意<b>不挂 {@code require}</b>（与 TimelineWidget.layers 相反）：timeline 是新
     * widget 无存量，而本 widget 有存量单层配置 —— 改造后旧配置的图层被 omitField 清空，
     * 若挂 require，存量 widget 每次保存都会被必填校验堵死；空 layers 由前端空态兜底，
     * 取数期空列表抛 {@code IllegalStateException}（timeline 同款）。
     */
    @FormField(ordinal = 17, desClazz = GanttLayer.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<GanttLayer> layers = new ArrayList<>();

    /** 行组排序：分组值字母序 / 组内首事件开始时间（Palantir Row ordering） */
    @FormField(ordinal = 18, type = FormFieldType.ENUM)
    public RowOrdering rowOrdering = RowOrdering.GROUP_ALPHABETICAL;

    /**
     * 网格粒度标记（Palantir Grid unit markers）：年/季/月/周/日/时/分/秒，
     * 可空 = Chart.js 时间轴自动（先例 pivot 的 rowGranularity：ENUM 可空不分桶）。
     */
    @FormField(ordinal = 19, type = FormFieldType.ENUM)
    public TimeGranularity gridUnit;

    /**
     * 时间窗起点的时间戳变量（Palantir Timeline start：「using a timestamp variable」）。
     * 留空 = 时间轴自适应数据范围。建议选 TIMESTAMP 型（DATE 型会带整日偏差）。
     *
     * <h3>变量用 {@code StaticConfig}（静态值）定义时，value 怎么填</h3>
     * 本字段消费的是变量的<b>求值结果</b>：静态值不走后端计算（{@code isBackendComputed()=false}），
     * 前端 {@code computeStatic} 将 value <b>原样字符串透传</b>（不做 {@code JSON.parse}），
     * 最终流入 {@code toEpochMs()} 归一 —— 容忍口径为 Date 直认 / 数字直认（当 epoch ms）/
     * 字符串走 {@code new Date()} 解析。因此：
     * <ul>
     *   <li>填<b>能被 {@code new Date()} 解析的日期串</b>即可（如 {@code 2026-12-04} 或
     *       带时间的 {@code 2026-12-04T09:30:00}），<b>不要</b>包成 JSON 对象
     *       {@code {"value":"..."}} —— 消费方不解析它，整串 {@code String()} 后只会归一成 null；</li>
     *   <li>「value 须符合 JSON 格式」的备注是给复合类型变量（ARRAY / STRUCT /
     *       OBJECT_SET_FILTER）的：那几类的消费方会显式 {@code JSON.parse}。本字段是标量
     *       时间戳场景，纯文本日期串即是合法的 JSON 标量，直接填即可；</li>
     *   <li>纯日期串（{@code 2026-12-04}）按<b>本地时区零点</b>解析，整日偏差由此而来 ——
     *       时间窗起点建议建 TIMESTAMP 型变量并填带时间的 ISO 串。</li>
     * </ul>
     */
    @FormField(ordinal = 20, type = FormFieldType.SELECTABLE)
    public String timelineStartVar;

    /** 时间窗终点的时间戳变量；留空 = 自适应 */
    @FormField(ordinal = 21, type = FormFieldType.SELECTABLE)
    public String timelineEndVar;

    /** 任务条行布局（Palantir Stacking options）：每事件一行 / 同行重叠 / 非重叠压缩 */
    @FormField(ordinal = 22, type = FormFieldType.ENUM)
    public Stacking stacking = Stacking.NEW_ROWS;

    /** 当前时间指示器：图上画一条「现在」竖线（纯前端渲染开关，不进 get_data 白名单） */
    @FormField(ordinal = 23, type = FormFieldType.ENUM)
    public Boolean showCurrentTime = Boolean.FALSE;

    /** 行组排序方向。 */
    public enum RowOrdering implements DescriptorUseableShortComment {
        GROUP_ALPHABETICAL("分组值字母序"),
        FIRST_EVENT_START("组内首事件开始时间");

        private final String comment;

        RowOrdering(String comment) {
            this.comment = comment;
        }

        @Override
        public String shortComment() {
            return comment;
        }
    }

    /** 任务条行布局。 */
    public enum Stacking implements DescriptorUseableShortComment {
        NEW_ROWS("每事件一行"),
        OVERLAP("同行允许重叠"),
        SMART_ROWS("非重叠压缩");

        private final String comment;

        Stacking(String comment) {
            this.comment = comment;
        }

        @Override
        public String shortComment() {
            return comment;
        }
    }

    /**
     * XStream 反序列化不跑构造器与字段初值：早于字段新增落盘的 widget 文件里
     * 这些字段可能整个缺失，回填默认值（先例 TimelineWidget/ChartPieWidget）。
     */
    private Object readResolve() {
        if (this.layers == null) {
            this.layers = new ArrayList<>();
        }
        if (this.rowOrdering == null) {
            this.rowOrdering = RowOrdering.GROUP_ALPHABETICAL;
        }
        if (this.stacking == null) {
            this.stacking = Stacking.NEW_ROWS;
        }
        if (this.showCurrentTime == null) {
            this.showCurrentTime = Boolean.FALSE;
        }
        return this;
    }

    @TISExtension
    public static class DescriptorImpl extends BaseWidgetDescriptor<IWorkshopWidget> {

        /**
         * 运行时中继过滤条件的<b>请求参数</b>（不是表单字段），发在 query string 里：
         * {@code {"图层标题": [{"property","operator","value"}]}}。
         * 协议与 {@code TimelineWidget.KEY_FILTERS_BY_LAYER} 一致：只送中继条件，
         * 静态条件由 ObjectSetVariable 内部施加。
         */
        public static final String KEY_FILTERS_BY_LAYER = "filtersByLayer";

        public static final String METHOD_GET_DATA = "get_data";

        public DescriptorImpl() {
            super();
            // === 时间窗变量（DATE+TIMESTAMP 型，不级联；*Var 命名走引用扫描器自动识别，
            // TestWidgetVariableContract 的 everySelectableBindingFieldIsRegistered 强制注册）===
            this.registerSelectOptions(KEY_TIMELINE_START_VAR, WidgetOptionHelper.getDateTimeVariableOptions());
            this.registerSelectOptions(KEY_TIMELINE_END_VAR, WidgetOptionHelper.getDateTimeVariableOptions());
        }

        @Override
        public String getDisplayName() {
            return "Gantt Chart";
        }

        @Override
        public WorkShopWidgetType getWidgetType() {
            return WorkShopWidgetType.GANTT_CHART;
        }

        /**
         * 服务端按层取数：每层标签 + 时间列 + 主键，层内按开始时间升序，行数封顶
         * {@link ObjectSetRowQuery#DEFAULT_MAX_ROWS}。响应按层分组回<b>整行</b>
         * （selectionVar 写回需要行引用）。
         *
         * <p>⚠️ 白名单是唯一决定字段能不能被读到的开关：漏掉 layers，widget.layers 恒为
         * null 且不报错。嵌套的 labelProp / eventType 内的时间属性由 createDescribable
         * 递归解析，不必逐一列出。rowOrdering / stacking / gridUnit / showCurrentTime /
         * timelineStartVar / timelineEndVar 全部是纯前端渲染项（前端消费变量值或本地布局），
         * <b>不进白名单</b>（先例 TimelineWidget 的 showLegend）。
         */
        public void httpProcess(IControlMsgHandler paramGetter, IPluginContext pluginContext, Context context) throws Exception {
            String methodType = paramGetter.getString("type");
            if (!METHOD_GET_DATA.equals(methodType)) {
                throw new IllegalStateException("illegal methodType:" + methodType);
            }
            JSONObject postContent = pluginContext.getJSONPostContent();
            RelevantFieldsContextAttrValMap<GanttChartWidget> attrs
                    = RelevantFieldsContextAttrValMap.createRelevantFieldsContext(paramGetter, context, postContent,
                    new RelevantFieldsContextAttrValMap.RelevantFieldKeys(KEY_LAYERS) {
                        @Override
                        protected List<String> toFieldValiateRelevantKeysCreator(Descriptor descriptor) {
                            return List.of(KEY_LAYERS, FIELD_CONDITIONAL_VISIBILITY);
                        }
                    });
            if (!attrs.validate().isValid()) {
                return;
            }
            GanttChartWidget widget = attrs.createPluginInstance();
            if (widget.layers == null || widget.layers.isEmpty()) {
                throw new IllegalStateException("Gantt chart widget layers can not be empty");
            }

            String filtersJson = paramGetter.getString(KEY_FILTERS_BY_LAYER);
            JSONObject filtersByLayer = StringUtils.isBlank(filtersJson)
                    ? new JSONObject() : JSONObject.parseObject(filtersJson);

            JSONArray layerResults = new JSONArray();
            for (GanttLayer layer : widget.layers) {
                layerResults.add(fetchLayer(widget, layer, filtersByLayer));
            }
            JSONObject biz = new JSONObject();
            biz.put("layers", layerResults);
            paramGetter.setBizResult(context, biz);
        }

        /**
         * 单层取数。列集合 = labelProp ∪ 事件时间列（TimeRange：start+end；Discrete：
         * timestamp）∪ groupByProperty ∪ hoverProperties[].property（这些列都来自
         * widget 配置、经级联候选约束过，属可信来源；主键由 createCriteria 单独补进）。
         * 层内按开始时间 DB 侧升序（排序列必须在 targetCols 白名单里，防注入边界）。
         */
        private static JSONObject fetchLayer(GanttChartWidget widget, GanttLayer layer,
                                             JSONObject filtersByLayer) {
            if (layer == null) {
                throw new IllegalStateException("Gantt layer can not be null");
            }
            if (StringUtils.isBlank(layer.dataSourceVar)) {
                throw new IllegalStateException("Gantt layer '" + layer.title + "' dataSourceVar can not be blank");
            }
            ObjectSetVariable objSetVar = WorkshopVariable.loadDetail(layer.dataSourceVar);
            if (!(objSetVar instanceof ObjectSetVariable)) {
                throw new IllegalStateException("Gantt layer '" + layer.title + "' dataSourceVar:'"
                        + layer.dataSourceVar + "' is not an object set variable");
            }

            AbstractGanttEventType eventType = layer.eventType;
            String startCol;
            String endCol; // Discrete 为 null
            if (eventType instanceof TimeRangeEventType timeRange) {
                startCol = timeRange.startProp;
                endCol = timeRange.endProp;
            } else if (eventType instanceof DiscreteEventType discrete) {
                startCol = discrete.timestampProp;
                endCol = null;
            } else {
                throw new IllegalStateException("Gantt layer '" + layer.title + "' illegal eventType:"
                        + (eventType == null ? "null" : eventType.getClass().getName()));
            }
            if (StringUtils.isBlank(startCol)) {
                throw new IllegalStateException("Gantt layer '" + layer.title + "' start time property can not be blank");
            }
            if (eventType instanceof TimeRangeEventType && StringUtils.isBlank(endCol)) {
                throw new IllegalStateException("Gantt layer '" + layer.title + "' end time property can not be blank");
            }

            // 运行期兜底：时间属性必须是时间型（DATE/TIMESTAMP）。保存期 validateAll 已拦，
            // 这里兜住绕过表单直调与「属性事后改型」。判据与文案与保存期共用同一谓词。
            for (String prop : new String[]{startCol, endCol}) {
                if (prop == null) {
                    continue;
                }
                String violation = GanttLayer.temporalPropViolation(
                        layer.title, objSetVar.getColsMeta(), prop, "时间");
                if (violation != null) {
                    throw new IllegalStateException(violation);
                }
            }

            Set<String> targetCols = new LinkedHashSet<>();
            targetCols.add(layer.labelProp);
            targetCols.add(startCol);
            if (endCol != null) {
                targetCols.add(endCol);
            }
            if (StringUtils.isNotBlank(layer.groupByProperty)) {
                targetCols.add(layer.groupByProperty);
            }
            if (layer.hoverProperties != null) {
                for (com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.HoverProperty hp : layer.hoverProperties) {
                    if (hp != null && StringUtils.isNotBlank(hp.property)) {
                        targetCols.add(hp.property);
                    }
                }
            }

            // ⚠️ 行数上限在数据库侧生效（SQL LIMIT），且与 setOrderBy 同一条 criteria：
            // 层内先 ORDER BY 再 LIMIT，截到的是时间上最早的 N 条 —— 不要挪到前端截
            ObjectTypeBinding.DataSourceQueryCriteria criteria
                    = ObjectSetRowQuery.createCriteria(new ArrayList<>(targetCols), objSetVar.getIdentityPropName(),
                    ObjectSetRowQuery.DEFAULT_MAX_ROWS);
            // DB 侧排序：按开始时间升序（展示顺序完全由前端 stacking/rowOrdering 决定）
            criteria.setOrderBy(startCol, true);

            applyLayerRelayedFilters(layer, objSetVar, criteria, filtersByLayer);

            List<RowMap> rows = objSetVar.executeQuery(criteria);

            JSONObject layerResult = new JSONObject();
            layerResult.put("title", layer.title);
            // 前端 selectionVar 写回与行高亮需要主键列名，后端明示下发（前端不猜）
            layerResult.put("identityProp", objSetVar.getIdentityPropName());
            layerResult.put("rows", rows);
            layerResult.put("truncated", rows.size() >= ObjectSetRowQuery.DEFAULT_MAX_ROWS);
            return layerResult;
        }

        /**
         * 施加本层的中继条件（{@code filtersByLayer} 以图层标题为键）。
         * 属性名来自 HTTP 请求，白名单由 {@code ObjectSetVariable#applyRuntimeFilters} 把守，
         * 这里不要自己调 {@code criteria.addFilter/addFilterCol}。
         * （照抄 TimelineWidget.applyLayerRelayedFilters）
         */
        private static void applyLayerRelayedFilters(GanttLayer layer, ObjectSetVariable objSetVar,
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
                    throw new IllegalArgumentException("Gantt layer '" + layer.title
                            + "' filter property can not be blank, index:" + i);
                }
                try {
                    runtime.add(new ObjectTypeBinding.FilterCriterion(
                            property, com.qlangtech.tis.plugin.ontology.impl.objtype.FilterOperator.parse(
                            filter.getString("operator")), filter.get("value")));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Gantt layer '" + layer.title + "' filter[" + i + "] "
                            + e.getMessage() + ", filters:" + layerFilters, e);
                }
            }
            objSetVar.applyRuntimeFilters(criteria, runtime);
        }
    }
}
