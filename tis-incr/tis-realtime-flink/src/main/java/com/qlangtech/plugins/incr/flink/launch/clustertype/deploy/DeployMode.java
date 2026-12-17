package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

/**
 * Flink Standalone 部署策略（多态 Describable）：类型身份由子类承担，判别与行为下沉子类，
 * 不旁挂平行枚举（多态体系旁挂同长度枚举 = 既定反模式）。
 *
 * <ul>
 *     <li>{@link LocalDeployMode} —— 本机部署：Flink 部署在 TIS 所在节点</li>
 *     <li>{@link RemoteDeployMode} —— 远端SSH部署：通过 SSH 在目标主机上部署 Flink，
 *     SSH 连接参数（sshUser/sshPort/authMethod）由该子类承载</li>
 * </ul>
 *
 * <p>基类刻意不声明任何 {@code @FormField} 字段（基类与子类字段在同一次
 * {@code PropertyType.buildPropertyTypes} 排序，各自声明会撞 ordinal），也因此本类不需要自己的 .json。
 * 同一取舍见 ontology 的 {@code AbstractSecondaryMetricConfig}、{@code ExecutionModeConfig}。</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public abstract class DeployMode implements Describable<DeployMode> {

    /**
     * 按部署策略创建执行通道（通道是部署编排与目标机器之间唯一的 I/O 出入口）
     *
     * @param deployHost 部署目标主机地址（宿主插件 host 字段值）
     */
    public abstract DeployExecChannel createExecChannel(String deployHost);

    /**
     * 当前运行环境是否支持本部署策略（宿主已先行排除 windows）
     */
    public abstract boolean environmentSupport();

    public abstract static class BasicDescriptor extends Descriptor<DeployMode> {
    }
}
