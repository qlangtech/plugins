package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

import java.io.Serializable;
import java.util.Collections;

/**
 * 甘特图事件的悬浮展示属性 —— {@code GanttLayer#hoverProperties} 的元素类
 * （type-13 逐行），对标 Palantir Gantt Chart 的 <i>Properties on hover</i>：
 * 鼠标悬浮事件条时逐行展示「属性名: 值」。
 *
 * <p>逐字照抄 {@code timeline.EventDisplayProperty} 的结构（单字段 property 既是
 * identity 也是候选随宿主数据源级联的字段）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public class HoverProperty implements Describable<HoverProperty>, Serializable,
        IPluginStore.MultiDescribleElement {

    private static final long serialVersionUID = 1L;

    public static final String KEY_PROPERTY = "property";

    /**
     * 悬浮展示的属性名；同时是本行的 identity（同一属性不会配两行）。
     */
    @FormField(ordinal = 0, identity = true, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String property;

    @Override
    public String identityValue() {
        return this.property;
    }

    @TISExtension
    public static class DefaultDescriptor
            extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<HoverProperty> {

        public DefaultDescriptor() {
            super();
            // 真实候选由宿主图层级联管道按 "hoverProperties[].property" 逐行回填，空表兜底
            this.registerSelectOptions(KEY_PROPERTY, Collections::emptyList);
        }

        @Override
        public String getDisplayName() {
            return "Hover Property";
        }

        @Override
        public String shortComment() {
            return "悬浮属性";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.List;
        }
    }
}
