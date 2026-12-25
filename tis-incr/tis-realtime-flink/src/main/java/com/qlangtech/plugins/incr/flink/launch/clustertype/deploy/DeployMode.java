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
     * 按部署策略创建执行通道（通道是部署编排与目标机器之间唯一的 I/O 出入口），
     * 目标主机地址由实现类经 {@link #getHost()} 自取
     */
    public abstract DeployExecChannel createExecChannel();

    /**
     * 部署目标主机地址：local 模式即 TIS 所在节点对外地址，remote 模式为 SSH 目标主机地址。
     * 宿主插件的部署编排（REST 探活、JobManager 地址组装等）统一经此多态取值，
     * 不再持有顶层 host 字段、也不再散落 {@code instanceof RemoteDeployMode} 判别
     */
    public abstract String getHost();

    /**
     * 当前运行环境是否支持本部署策略（宿主已先行排除 windows）
     */
    public abstract boolean environmentSupport();

    /**
     * 部署后的 flink 进程是否离线运行（写入 -DnotFetchFromCenterRepository=true）：
     * local 模式 flink 进程与 TIS console 共享同一 dataDir，tpi 插件已在本机，离线免重复同步；
     * remote 模式远端 dataDir 无法保证预置，且任务 manifest 恒携带 per-app tpi
     * （flink/&lt;appName&gt;.tpi，应用部署后才存在），首次任务提交必须经中心仓库在线同步，
     * 离线会导致 flink 节点插件目录为空、TIS 初始化报
     * {@code have not found any plugin in :<dataDir>/libs/plugins}
     */
    public abstract boolean notFetchFromCenterRepository();

    public abstract static class BasicDescriptor extends Descriptor<DeployMode> {
    }
}
