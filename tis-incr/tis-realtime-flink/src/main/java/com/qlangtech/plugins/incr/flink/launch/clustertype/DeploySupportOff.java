package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.extension.AIAssistSupport;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.util.IPluginContext;

/**
 * {@link Standalone#deploySupport} 的「关闭」候选（零字段）：不开启自动部署兜底。
 *
 * <p>选它时发布 job 过程中 flinkCluster 服务不可用将原样报错（FLINK_INSTANCE_LOSS_OF_CONTACT），
 * 不会尝试自动部署。零字段子类按「子类 .json 存在性规则」<b>没有</b>同名 .json。</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class DeploySupportOff extends AIAssistSupport<Standalone> {

    @Override
    public String getDescription() {
        return "不开启自动部署";
    }

    @Override
    public boolean environmentSupport() {
        // off 永不参与自动部署
        return false;
    }

    @Override
    public Standalone startProcess(IAgentContext agentContext, IPluginContext pluginContext, Context context) {
        throw new UnsupportedOperationException("deploySupport is off, auto deploy shall never be triggered");
    }

    @Override
    public DeploySupportOff createConfigInstance() {
        return this;
    }

    @Override
    public String identityValue() {
        return Descriptor.SWITCH_OFF;
    }

    @TISExtension
    public static class DftDesc extends BasicParamsConfigDescriptor {
        public DftDesc() {
            // getDisplayName() 默认返回 paramsConfigType，即 "off"
            super(Descriptor.SWITCH_OFF);
        }
    }
}
