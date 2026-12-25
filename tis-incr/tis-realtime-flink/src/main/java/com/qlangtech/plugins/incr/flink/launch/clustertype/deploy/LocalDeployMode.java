package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.qlangtech.tis.config.BasicConfig;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.realtime.utils.NetUtils;

/**
 * 本机部署：Flink 部署在 TIS 所在节点（历史行为，默认部署策略）
 *
 * <p>零字段子类 → 按「子类 .json 存在性规则」必须<b>没有</b>同名 .json。</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class LocalDeployMode extends DeployMode {

    @Override
    public DeployExecChannel createExecChannel() {
        return new LocalExecChannel();
    }

    /**
     * 本机部署无用户可配的目标主机：即 TIS 所在节点对外地址（对齐原宿主插件顶层 host 字段的 dftVal 语义）
     */
    @Override
    public String getHost() {
        return NetUtils.getHost();
    }

    @Override
    public boolean environmentSupport() {
        // docker 容器内部署本地 Flink 不受支持（历史约束）
        return !BasicConfig.inDockerContainer();
    }

    /**
     * 本机部署：flink 进程与 TIS console 同节点共享 dataDir，tpi 插件已就绪，离线运行免重复同步
     */
    @Override
    public boolean notFetchFromCenterRepository() {
        return true;
    }

    @TISExtension
    public static class DftDesc extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "local";
        }

        @Override
        public String shortComment() {
            return "本机部署：Flink部署在TIS所在节点";
        }
    }
}
