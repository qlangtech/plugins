package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;

import java.util.Collections;

/**
 * 事件类型「区间」实现：事件由开始 + 结束两个日期/时间戳属性定位
 * （对标 Palantir 的 <i>Event type → Time range</i>）。
 *
 * <p>附带「无结束时间事件的处理」（对标 <i>Handling events with no end time</i> 三选一）：
 * {@link NoEndTimeMode#EXCLUDE} 不上图 / {@link NoEndTimeMode#DRAW_AS_POINT} 以开始时间
 * 画成点 / {@link NoEndTimeMode#USE_FALLBACK} 用后备时间戳变量充当结束时间。
 * 三个字段平铺在本实现内 —— 它们只对区间事件有意义，挂在这里后「选了 Discrete 却还
 * 配着后备变量」的矛盾状态在类型层面不可表示。
 *
 * <p>候选：startProp / endProp 由宿主图层（{@code GanttLayer}）的级联管道按
 * {@code "eventType.startProp"} / {@code "eventType.endProp"} 两段路径逐字段回填
 * （且只列时间型候选）；{@code fallbackEndVar} 是时间戳<b>变量</b>绑定，不级联，
 * 候选 = DATE+TIMESTAMP 型变量（{@code WidgetOptionHelper.getDateTimeVariableOptions()}）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public class TimeRangeEventType extends AbstractGanttEventType {

    private static final long serialVersionUID = 1L;

    public static final String KEY_START_PROP = "startProp";
    public static final String KEY_END_PROP = "endProp";
    public static final String KEY_NO_END_MODE = "noEndMode";
    public static final String KEY_FALLBACK_END_VAR = "fallbackEndVar";

    /** 事件开始时间属性 */
    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String startProp;

    /** 事件结束时间属性 */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String endProp;

    /** 无结束时间事件的处理方式；Java 初值 EXCLUDE（最保守：缺数据不上图） */
    @FormField(ordinal = 2, type = FormFieldType.ENUM)
    public NoEndTimeMode noEndMode = NoEndTimeMode.EXCLUDE;

    /**
     * 后备结束时间变量（{@code noEndMode = USE_FALLBACK} 时消费，其余档留空即可）。
     * 字段名 {@code *Var} 结尾走本包变量绑定字段命名约定（引用扫描器自动识别）。
     */
    @FormField(ordinal = 3, type = FormFieldType.SELECTABLE)
    public String fallbackEndVar;

    private Object readResolve() {
        if (this.noEndMode == null) {
            this.noEndMode = NoEndTimeMode.EXCLUDE;
        }
        return this;
    }

    /** 无结束时间事件的处理方式。 */
    public enum NoEndTimeMode implements DescriptorUseableShortComment {
        EXCLUDE("剔除：无结束时间的事件不上图"),
        DRAW_AS_POINT("画成点：以开始时间定位"),
        USE_FALLBACK("补齐：用后备时间戳变量充当结束时间");

        private final String comment;

        NoEndTimeMode(String comment) {
            this.comment = comment;
        }

        @Override
        public String shortComment() {
            return comment;
        }
    }

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
            // 时间属性候选由宿主图层级联管道回填（且逐字段覆盖为时间型候选），这里空表兜底
            this.registerSelectOptions(KEY_START_PROP, Collections::emptyList);
            this.registerSelectOptions(KEY_END_PROP, Collections::emptyList);
            // 后备结束时间：DATE+TIMESTAMP 型变量，不级联
            this.registerSelectOptions(KEY_FALLBACK_END_VAR, WidgetOptionHelper.getDateTimeVariableOptions());
        }

        @Override
        public String getDisplayName() {
            return "Time Range";
        }

        @Override
        public String shortComment() {
            return "区间事件（开始+结束）";
        }
    }
}
