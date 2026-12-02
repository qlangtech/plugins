package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

import java.io.Serializable;

/**
 * 事件标题取值方式的抽象基类（三态多态）。
 *
 * <p>对标 Palantir Timeline 的 <i>Event title</i>（Object title / Property title /
 * Custom title 三选一）。由平铺 ENUM（{@code titleMode}）+ 两个旁挂字段（{@code titleProperty}
 * / {@code customTitle}）改造而来：字段归各自子类后，「选了对象标题却还留着自定义文本」
 * 这种自相矛盾的落盘状态在类型层面不可表示，渲染端也不再需要「严格按 mode 忽略另两个字段」
 * 的纪律约束 —— 每种方式只看得见自己的字段。
 *
 * <ul>
 *   <li>{@link ObjectTitleMode} —— 零字段，用对象主键（identity 属性）的行值；</li>
 *   <li>{@link PropertyTitleMode} —— 持有 {@code titleProperty}（候选随图层 dataSourceVar
 *       级联，三段路径 {@code titleMode.titleProperty}）；</li>
 *   <li>{@link CustomTitleMode} —— 持有 {@code customTitle}（本图层统一固定文案）。</li>
 * </ul>
 *
 * <p>本类<b>刻意不声明任何 {@code @FormField} 字段</b>：字段全在子类里。ordinal 在同一次
 * {@code PropertyType.buildPropertyTypes} 里排序，基类与子类各声明一份会撞号。也因此本类
 * 不需要自己的 {@code .json}。
 *
 * <p>形态对齐 {@code chartxy.AbstractLegendConfig} / {@code chartxy.AbstractLayerType}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public abstract class AbstractTitleMode
        implements Describable<AbstractTitleMode>, Serializable {

    private static final long serialVersionUID = 1L;

    public abstract static class BasicDescriptor extends Descriptor<AbstractTitleMode> {
    }
}
