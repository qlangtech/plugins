package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

import java.io.Serializable;

/**
 * 甘特图事件配色的抽象基类（Default / Static 两态多态）—— 对标 Palantir Gantt Chart 的
 * <i>Event color</i>（Static / Property / Dynamic）。当前实现两态：
 * <ul>
 *   <li>{@link DefaultEventColor} —— 零字段，前端按图层顺序取调色板自动配色；</li>
 *   <li>{@link StaticEventColor} —— 本图层事件统一用构建者指定的颜色。</li>
 * </ul>
 * Property / Dynamic（本体条件格式规则驱动配色）留待后续：需要「按属性取色」的本体
 * API 支撑（当前条件格式规则只挂在指标卡的度量上，不在属性上），与
 * chart-pie 的 ontology colors 结论一致。
 *
 * <p>本类<b>刻意不声明任何 {@code @FormField} 字段</b>：字段全在子类里，基类与子类各声明
 * 一份会 ordinal 撞号；也因此本类不需要自己的 {@code .json}。
 * 形态对齐 {@code timeline.AbstractEventColor} / {@code chartpie.AbstractSegmentColor}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public abstract class AbstractEventColor
        implements Describable<AbstractEventColor>, Serializable {

    private static final long serialVersionUID = 1L;

    public abstract static class BasicDescriptor extends Descriptor<AbstractEventColor> {
    }
}
