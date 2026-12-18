package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

/**
 * {@link Standalone#deploySupport} 的抽象插件类（off/on 多态基类）：发布 job 过程中
 * flinkCluster 指向的服务不可用时的自动部署兜底开关。
 *
 * <ul>
 *     <li>{@link DeploySupportOff} —— 零字段，不开启兜底（服务不可用原样报错）</li>
 *     <li>{@link DeploySupportOn} —— 开启：{@code autoDeployRef} 按名称引用一个已持久化的
 *     {@link StandaloneFlinkDeployingAIAssistSupport} 实例，服务不可用时触发其自动部署</li>
 * </ul>
 *
 * <p>基类刻意不声明任何 {@code @FormField} 字段（基类与子类字段在同一次
 * {@code PropertyType.buildPropertyTypes} 排序，各自声明会撞 ordinal），也因此本类不需要自己的 .json。
 * 模式同 ontology 的 {@code AbstractSecondaryMetricConfig}。</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public abstract class FlinkDeploySupport implements Describable<FlinkDeploySupport> {

    public abstract static class BasicDescriptor extends Descriptor<FlinkDeploySupport> {
    }
}
