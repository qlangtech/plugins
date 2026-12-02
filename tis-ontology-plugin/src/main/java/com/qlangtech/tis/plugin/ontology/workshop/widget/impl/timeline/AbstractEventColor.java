package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

import java.io.Serializable;

/**
 * 时间线事件配色的抽象基类（Default / Static 两态多态）。
 *
 * <p>对标 Palantir Timeline 的 <i>Event appearance → Color</i>
 * （Default / Static / Dynamic）：当前实现两态 ——
 * <ul>
 *   <li>{@link DefaultEventColor} —— 零字段，由前端按图层顺序取调色板自动配色；</li>
 *   <li>{@link StaticEventColor} —— 本图层事件统一用构建者指定的颜色。</li>
 * </ul>
 * Dynamic（条件格式规则驱动配色）留待后续：它需要一套「条件 → 颜色」的规则子表单体系，
 * 与本轮「先让时间线可视化完整闭环」的目标无关。
 *
 * <p>本类<b>刻意不声明任何 {@code @FormField} 字段</b>：字段全在子类里。ordinal 在同一次
 * {@code PropertyType.buildPropertyTypes} 里排序，基类与子类各声明一份会撞号。也因此本类
 * 不需要自己的 {@code .json}。
 *
 * <p>形态对齐 {@code chartxy.AbstractLegendConfig}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public abstract class AbstractEventColor
        implements Describable<AbstractEventColor>, Serializable {

    private static final long serialVersionUID = 1L;

    public abstract static class BasicDescriptor extends Descriptor<AbstractEventColor> {
    }
}
