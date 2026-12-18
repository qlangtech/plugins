package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.TISExtension;

/**
 * {@link Standalone#deploySupport} 的「关闭」候选（零字段）：不开启自动部署兜底。
 *
 * <p>选它时发布 job 过程中 flinkCluster 服务不可用将原样报错（FLINK_INSTANCE_LOSS_OF_CONTACT），
 * 不会尝试自动部署。零字段子类按「子类 .json 存在性规则」<b>没有</b>同名 .json。</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class DeploySupportOff extends FlinkDeploySupport {


    @TISExtension
    public static class DftDesc extends FlinkDeploySupport.BasicDescriptor {

        @Override
        public String getDisplayName() {
            return Descriptor.SWITCH_OFF;
        }
    }
}
