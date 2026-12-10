package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

import java.io.Serializable;

/**
 * 饼图扇区配色的抽象基类（Default / Static 两态多态）—— 对标 Palantir Pie Chart 的
 * <i>Segment display → Color</i>。
 *
 * <ul>
 *   <li>{@link DefaultSegmentColor} —— 零字段，前端按扇区序取内置调色板自动配色；</li>
 *   <li>{@link StaticSegmentColor} —— 构建者给该扇区指定固定颜色。</li>
 * </ul>
 *
 * <p>本类<b>刻意不声明任何 {@code @FormField} 字段</b>：字段全在子类里，基类与子类各声明
 * 一份会 ordinal 撞号；也因此本类不需要自己的 {@code .json}。
 * 形态对齐 {@code timeline.AbstractEventColor} / {@code chartxy.AbstractLegendConfig}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public abstract class AbstractSegmentColor
        implements Describable<AbstractSegmentColor>, Serializable {

    private static final long serialVersionUID = 1L;

    public abstract static class BasicDescriptor extends Descriptor<AbstractSegmentColor> {
    }
}
