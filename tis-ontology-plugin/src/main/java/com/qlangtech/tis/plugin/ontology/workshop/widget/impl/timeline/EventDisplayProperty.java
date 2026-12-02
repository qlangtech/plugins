package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline;

import com.google.common.collect.Lists;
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
import java.util.List;

/**
 * 时间线事件的展示属性 —— 事件卡片上除标题与时间戳外，逐行「属性名: 值」展示的对象属性。
 *
 * <p>对标 Palantir Timeline 的 <i>Event properties → Specific properties</i>
 * （「specify which object properties to be displayed」）。整层不配任何行 = 只展示
 * 标题与时间戳，同样是合法形态（对应 Palantir 的 <i>Prominent properties</i> 的极简版）。
 *
 * <h3>为什么 property 是 SELECTABLE 而不是 ENUM</h3>
 * 候选是「图层数据源变量所指对象类型的属性名」——运行时外部数据，不是硬编码集合。
 * 本类自己看不到宿主 {@link TimelineLayer} 的 {@code dataSourceVar}（元组行的校验上下文里
 * 没有兄弟字段的值），真实的候选由宿主的级联管道逐行回填：
 * {@code valueChangePipe("dataSourceVar", "displayProperties[].property")}，
 * 其中 {@code []} 是「作用于列表里的每一条记录」的前端语法标记。先例
 * {@code SeriesConfig#segmentBy}，机制说明见该字段 javadoc。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public class EventDisplayProperty implements Describable<EventDisplayProperty>, Serializable,
        IPluginStore.MultiDescribleElement {

    private static final long serialVersionUID = 1L;

    /**
     * 属性字段名。抽成常量是为了让宿主级联声明的 {@code toField} 能被测试逐字核对：
     * {@code TimelineLayer.KEY_DISPLAY_PROPERTIES + "[]." + KEY_PROPERTY} 写错一个字符
     * 就是静默失效（候选恒空、不报错）。
     */
    public static final String KEY_PROPERTY = "property";

    @FormField(ordinal = 0, identity = true, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String property;

    @Override
    public String identityValue() {
        return this.property;
    }

    @TISExtension
    public static class DefaultDescriptor
            extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<EventDisplayProperty> {

        public DefaultDescriptor() {
            super();
            // SELECTABLE 字段必须在 descriptor 上登记候选来源，否则 DescriptorsJSON#getSelectOptions
            // 直接抛异常、整张表单打不开。这里登记空列表作兜底：真实候选由宿主 TimelineLayer
            // 的级联管道在渲染期逐行回填（见类注释）。先例 SeriesConfig#segmentBy。
            this.registerSelectOptions(KEY_PROPERTY, Collections::emptyList);
        }

        @Override
        public String getDisplayName() {
            return "Event Display Property";
        }

        @Override
        public String shortComment() {
            return "事件展示属性";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.List;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // width 是百分比（见前端 MultiChildViewDescriptor.colWidth）
            return Lists.newArrayList(new ColConfig(KEY_PROPERTY, 100).setClickable());
        }

        @Override
        public int maxHeight() {
            return 200;
        }
    }
}
