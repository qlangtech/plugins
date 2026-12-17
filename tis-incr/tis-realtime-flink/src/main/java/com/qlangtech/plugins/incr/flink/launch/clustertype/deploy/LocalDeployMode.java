package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.qlangtech.tis.config.BasicConfig;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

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
    public DeployExecChannel createExecChannel(String deployHost) {
        return new LocalExecChannel();
    }

    @Override
    public boolean environmentSupport() {
        // docker 容器内部署本地 Flink 不受支持（历史约束）
        return !BasicConfig.inDockerContainer();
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
