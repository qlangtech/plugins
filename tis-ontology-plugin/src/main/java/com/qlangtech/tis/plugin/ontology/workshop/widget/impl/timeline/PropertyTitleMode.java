package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;

import java.util.Collections;

/**
 * 事件标题的「属性值」实现：事件标题取行里 {@link #titleProperty} 属性的值。
 *
 * <p>字段从宿主 {@link TimelineLayer} 下沉到本子类（多态化的动因见
 * {@link AbstractTitleMode} 的 javadoc）。候选仍随宿主的 {@code dataSourceVar} 级联 ——
 * 三段路径 {@code titleMode.titleProperty}（穿越多态子表单，前端 propValChange 会逐个
 * 改写每个 impl 的候选；先例 {@code ChartLayer} 的 {@code series[].aggregation.property}）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public class PropertyTitleMode extends AbstractTitleMode {

    private static final long serialVersionUID = 1L;

    public static final String KEY_TITLE_PROPERTY = "titleProperty";

    /**
     * 标题属性 —— 候选随宿主图层的数据源变量级联（三段 toField），本类自己看不到宿主的
     * {@code dataSourceVar}（多态子表单的校验上下文里没有兄弟字段的值），故声明
     * {@code SELECTABLE} + 空候选注册，真实候选由宿主级联管道回填。
     * 先例 {@code SeriesConfig#segmentBy} / {@code ChartPieWidget#labelProperty}。
     */
    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE)
    public String titleProperty;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
            // SELECTABLE 字段必须在 descriptor 上登记候选来源，否则 DescriptorsJSON#getSelectOptions
            // 直接抛异常、整张表单打不开。空列表兜底：真实候选由宿主 TimelineLayer 的级联管道
            // 在渲染期回填（三段路径 titleMode.titleProperty）。
            this.registerSelectOptions(KEY_TITLE_PROPERTY, Collections::emptyList);
        }

        @Override
        public String getDisplayName() {
            return "Property Title";
        }

        @Override
        public String shortComment() {
            return "属性值（取所选属性的行值）";
        }
    }
}
