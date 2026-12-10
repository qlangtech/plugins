package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

import java.io.Serializable;

/**
 * 甘特图事件类型的抽象基类（Time Range / Discrete 两态多态）—— 对标 Palantir Gantt Chart
 * 的 <i>Event type</i> 二选一：
 * <ul>
 *   <li>{@link TimeRangeEventType} —— 事件是一段区间：开始 + 结束时间属性；
 *       附带「无结束时间处理」（Exclude / Draw as point / Fallback timestamp）；</li>
 *   <li>{@link DiscreteEventType} —— 事件是一个时刻点：单一日期/时间戳属性。</li>
 * </ul>
 *
 * <p>字段归各自子类后，「选了 Discrete 却还留着结束时间属性/后备变量」这种状态在
 * 类型层面不可表示 —— 动因与范式见 {@code timeline.AbstractTitleMode}。
 *
 * <p>本类<b>刻意不声明任何 {@code @FormField} 字段</b>：字段全在子类里（ordinal 撞号动因），
 * 因此不需要自己的 {@code .json}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public abstract class AbstractGanttEventType
        implements Describable<AbstractGanttEventType>, Serializable {

    private static final long serialVersionUID = 1L;

    public abstract static class BasicDescriptor extends Descriptor<AbstractGanttEventType> {
    }
}
