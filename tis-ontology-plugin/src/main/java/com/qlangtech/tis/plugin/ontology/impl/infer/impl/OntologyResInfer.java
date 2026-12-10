package com.qlangtech.tis.plugin.ontology.impl.infer.impl;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

import java.util.List;
import java.util.function.Function;

/**
 * 本体资源（ValueType / SharedProperty 等）LLM 推理开关的多态抽象基类。
 *
 * <p>宿主 {@link com.qlangtech.tis.plugin.ontology.impl.infer.InferOntologyFromLLMStep2Prompt}
 * 原先用「布尔开关 + TEXTAREA 提示词」两个独立字段表达同一件事，开关与提示词是两个真值来源，
 * 能造出「开关开了提示词为空」「配了提示词但开关关了」的自相矛盾状态。现改为 off / on 两态多态
 * Describable（先例：{@code workshop/widget/impl/metric/AbstractSecondaryMetricConfig} 族）：
 * <ul>
 *   <li>{@link OntologyResInferOff} —— 零字段，关闭该资源的推理；</li>
 *   <li>{@link ValueTypeInferOn} —— 启用 ValueType 推理，自带默认提示词；</li>
 *   <li>{@link SharedPropertyInferOn} —— 启用 SharedProperty 推理，自带默认提示词。</li>
 * </ul>
 *
 * <p>两个 On 实现在各自宿主字段上互斥（valueTypeInfer 只见 Off + ValueTypeOn，
 * sharedPropertyInfer 只见 Off + SharedPropertyOn），候选裁剪由宿主 descriptor
 * 构造函数注入 {@code subDescEnumFilter} 完成（消费方
 * {@code PropertyType.applicableDescriptors(boolean)}），
 * 静态过滤入口是 {@link #descFilter}。
 *
 * <p>本类<b>刻意不声明任何 {@code @FormField} 字段</b>：字段全在子类里。ordinal 在同一次
 * {@code PropertyType.buildPropertyTypes} 里排序，基类与子类各声明一份会撞号。
 * 也因此本类不需要自己的 {@code .json}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public abstract class OntologyResInfer implements Describable<OntologyResInfer> {

    /**
     * 是否启用该本体资源的 LLM 推理
     */
    public abstract boolean enable();

    /**
     * 推理提示词，仅当 {@link #enable()} 为 true 时有意义；Off 实现返回 null
     */
    public abstract String getPrompt();

    /**
     * 供宿主字段 {@code subDescEnumFilter} Groovy 脚本调用的候选过滤入口
     * （先例：{@code OntologyActionRule.descFilter}）。
     *
     * @param desc     框架下发的全部候选 descriptor（Groovy 模板形参名固定为 desc）
     * @param accepted 本字段放行的 descriptor 类型清单
     * @return 过滤后的候选，保持原顺序
     */
    public static List<Descriptor> descFilter(List<? extends Descriptor> desc //
            , Class<? extends Descriptor>... accepted) {
        List<Class<? extends Descriptor>> acceptTypes = List.of(accepted);
        return desc.stream().filter((d) ->
                        acceptTypes.stream().anyMatch((t) -> t.isAssignableFrom(d.getClass())))
                .collect(java.util.stream.Collectors.toList());
    }

    public abstract static class BasicDescriptor extends Descriptor<OntologyResInfer> {
    }
}

