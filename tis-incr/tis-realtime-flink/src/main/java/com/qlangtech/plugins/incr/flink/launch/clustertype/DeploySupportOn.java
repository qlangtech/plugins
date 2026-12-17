package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.util.HeteroEnum;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.lang.StringUtils;

import java.util.Optional;

/**
 * {@link Standalone#deploySupport} 的「开启」候选：发布 job 过程中 flinkCluster 指向的服务
 * 不可用时，按 {@link #autoDeployRef} 引用的部署支持插件实例触发自动部署兜底（幂等，
 * 服务已存活则复用现有集群），随后继续原发布流程。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class DeploySupportOn extends FlinkDeploySupport {

    public static final String KEY_AUTO_DEPLOY_REF = "autoDeployRef";

    /**
     * 引用已持久化的 {@link StandaloneFlinkDeployingAIAssistSupport} 部署支持插件实例（按名称）
     */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String autoDeployRef;

    /**
     * 按 {@link #autoDeployRef} 解析引用的部署支持插件实例（store 内按 name 匹配）
     */
    public StandaloneFlinkDeployingAIAssistSupport getDeploySupportCfg() {
        if (StringUtils.isEmpty(this.autoDeployRef)) {
            throw new IllegalStateException("autoDeployRef can not be empty, please select deploy support plugin first");
        }
        IPluginStore<StandaloneFlinkDeployingAIAssistSupport> store = StandaloneFlinkDeployingAIAssistSupport
                .getTargetPluginStore(StandaloneFlinkDeployingAIAssistSupport.KEY_IDENTITY_NAME);
        for (StandaloneFlinkDeployingAIAssistSupport deploySupport : store.getPlugins()) {
            if (StringUtils.equals(deploySupport.identityValue(), this.autoDeployRef)) {
                return deploySupport;
            }
        }
        throw new IllegalStateException("can not find deploy support plugin instance by ref:" + this.autoDeployRef);
    }

    @Override
    public String getDescription() {
        return "开启自动部署";
    }

    @Override
    public boolean environmentSupport() {
        return true;
    }

    @Override
    public Standalone startProcess(IAgentContext agentContext, IPluginContext pluginContext, Context context) {
        // 委托引用的部署支持插件实例执行自动部署
        return this.getDeploySupportCfg().startProcess(agentContext, pluginContext, context);
    }

    @Override
    public DeploySupportOn createConfigInstance() {
        return this;
    }

    @Override
    public String identityValue() {
        return Descriptor.SWITCH_ON;
    }

    @TISExtension
    public static class DftDesc extends BasicParamsConfigDescriptor {
        public DftDesc() {
            // getDisplayName() 默认返回 paramsConfigType，即 "on"
            super(Descriptor.SWITCH_ON);
            // autoDeployRef 候选/creator 均惰性求值：descriptor 扫描期不触发 params store 加载。
            // creator 指向部署支持插件（paramCfg 路由），candidatePlugins 须含
            // StandaloneFlinkDeployingAIAssistSupport 对应条目，前端「配置」入口才能新建/编辑实例
            this.registerSelectOptions(KEY_AUTO_DEPLOY_REF, PluginExtraProps.FieldRefConfig.lazy( //
                    DeploySupportOn::createDeploySupportCreator, //
                    () -> StandaloneFlinkDeployingAIAssistSupport.getTargetPluginStore( //
                            StandaloneFlinkDeployingAIAssistSupport.KEY_IDENTITY_NAME).getPlugins()));
        }
    }

    /**
     * creator：candidatePlugins 提供部署支持插件（params-cfg 分类）对应条目，
     * descName/targetItemDesc 均为 {@link StandaloneFlinkDeployingAIAssistSupport#KEY_IDENTITY_NAME}
     * （即其 DefaultDesc 的 displayName）
     */
    private static PluginExtraProps.FieldRefCreator createDeploySupportCreator() {
        PluginExtraProps.FieldRefCreator creator = new PluginExtraProps.FieldRefCreator();
        creator.setLabel("配置");
        creator.setAssistType(PluginExtraProps.RouterAssistType.paramCfg);
        creator.addCandidatePlugin(new PluginExtraProps.CandidatePlugin( //
                StandaloneFlinkDeployingAIAssistSupport.KEY_IDENTITY_NAME //
                , Optional.of(StandaloneFlinkDeployingAIAssistSupport.KEY_IDENTITY_NAME) //
                , HeteroEnum.PARAMS_CONFIG.identity));
        return creator;
    }
}
