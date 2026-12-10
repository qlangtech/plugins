package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

import java.util.Collections;

/**
 * 事件类型「时刻点」实现：事件由单一日期/时间戳属性定位
 * （对标 Palantir 的 <i>Event type → Discrete</i>：「Display events as a single point
 * on the chart using a single date or timestamp property」）。前端渲染为细条
 * （epsilon 宽度保证任意缩放下可见）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public class DiscreteEventType extends AbstractGanttEventType {

    private static final long serialVersionUID = 1L;

    public static final String KEY_TIMESTAMP_PROP = "timestampProp";

    /** 事件时刻属性 */
    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String timestampProp;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
            // 候选由宿主图层级联管道回填（两段路径），这里空表兜底
            this.registerSelectOptions(KEY_TIMESTAMP_PROP, Collections::emptyList);
        }

        @Override
        public String getDisplayName() {
            return "Discrete";
        }

        @Override
        public String shortComment() {
            return "时刻事件（单时间属性）";
        }
    }
}
