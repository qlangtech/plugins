/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.plugins.incr.flink.common.FlinkCluster;
import com.qlangtech.plugins.incr.flink.launch.FlinkTaskNodeController;
import com.qlangtech.plugins.incr.flink.launch.TISFlinkCDCStreamFactory;
import com.qlangtech.tis.config.ParamsConfig;
import com.qlangtech.tis.config.flink.IFlinkCluster;
import com.qlangtech.tis.config.flink.JobManagerAddress;
import com.qlangtech.tis.coredefine.module.action.TargetResName;
import com.qlangtech.tis.datax.job.ServerLaunchToken.FlinkClusterType;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.lang.TisException;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.DescribableJSON;
import org.apache.commons.lang.StringUtils;
import org.apache.flink.client.program.ClusterClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Optional;

/**
 * @author: 百岁（baisui@qlangtech.com）
 * @create: 2024-01-07 10:39
 **/
public class Standalone extends AbstractClusterType {

    private static final Logger logger = LoggerFactory.getLogger(Standalone.class);

    public static final String KEY_FIELD_DEPLOY_SUPPORT = "deploySupport";

    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String flinkCluster;

    /**
     * 自动部署兜底（off/on 多态）：发布 job 时若 flinkCluster 指向的服务不可用，
     * 开启状态下按 {@link DeploySupportOn#autoDeployRef} 引用的部署支持插件自动部署
     */
    @FormField(ordinal = 2, validate = {Validator.require})
    public FlinkDeploySupport deploySupport = new DeploySupportOff();

    @Override
    protected JSONObject createClusterMeta(ClusterClient restClient) {
        return ClusterType.createClusterMeta(getClusterType(), restClient, null);
    }

    @Override
    public void removeInstance(TISFlinkCDCStreamFactory factory, TargetResName collection) throws Exception {
        FlinkTaskNodeController nodeController = new FlinkTaskNodeController(factory);
        nodeController.removeInstance(collection);
    }

    @Override
    public FlinkClusterType getClusterType() {
        return FlinkClusterType.Standalone;
    }

    public FlinkCluster getClusterCfg() {
        return ParamsConfig.getItem(this.flinkCluster, FlinkCluster.KEY_DISPLAY_NAME);
    }

    @Override
    public ClusterClient createRestClusterClient() {
        return this.getClusterCfg().createConfigInstance();
    }

    @Override
    public JobManagerAddress getJobManagerAddress() {
        return this.getClusterCfg().getJobManagerAddress();
    }

    /**
     * XStream 不走构造器与字段初值：旧存量 XML 缺 deploySupport 元素时反序列化得 null，兜底为 off
     * （宿主字段四件套之一，见 off/on 多态改造先例）
     */
    private Object readResolve() {
        if (this.deploySupport == null) {
            this.deploySupport = new DeploySupportOff();
        }
        return this;
    }

    @Override
    protected void beforeDeploy(TargetResName collection) throws Exception {
        try {
            this.checkUseable(collection, false, -1);
        } catch (TisException unavailable) {
            if (this.deploySupport instanceof DeploySupportOn deployOn) {
                // 自动部署兜底：幂等（服务已存活则复用现有集群）；部署后原 flinkCluster 地址即存活
                // （一致性校验保证 deploySupport 的目标地址 getHost()/port 与 flinkCluster 一致），后续发布流程不变
                logger.info("flinkCluster:{} unreachable, fallback to auto deploy support", this.flinkCluster);
                deployOn.getDeploySupportCfg().startProcess();
            } else {
                // off：保持原行为原样抛出
                throw unavailable;
            }
        }
    }

    @TISExtension
    public static class DftDescriptor extends BaseClusterTypeDescriptor {
        public DftDescriptor() {
            super();
            this.registerSelectOptions(KEY_FIELD_FLINK_CLUSTER, () -> ParamsConfig.getItems(IFlinkCluster.KEY_DISPLAY_NAME));
        }

        @Override
        public String shortComment() {
            return "连接已有独立集群";
        }

        @Override
        protected boolean verify(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            try {
                Standalone standalone = postFormVals.newInstance();
                standalone.checkUseable(null, false, -1);
            } catch (TisException e) {
                if (e.errCode.map((ec)
                                -> ec.getCode() == TisException.ErrorCode.FLINK_INSTANCE_LOSS_OF_CONTACT)
                        .isPresent()) {
                    // 说明远端flink 端口：8081还没有启动，或许是压根没有部署，或许是部署了而还没有启动都有可能
                }
                msgHandler.addFieldError(context, KEY_FIELD_FLINK_CLUSTER, e.getMessage());
                return false;
            }
            return true;
        }

        @Override
        protected boolean validateAll(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            Standalone standalone = postFormVals.newInstance();

            // ① 一致性校验前置（纯配置级、无 IO）：deploySupport 引用的部署支持插件必须可解析，且
            // host/port 与 flinkCluster 指向的 JobManager 地址一致（运行期自动部署兜底依赖该约定：
            // 部署完成后原 flinkCluster 地址即存活）。配置级校验先行 fail-fast，避免耗时数分钟的
            // 自动部署因地址不一致而白跑
            StandaloneFlinkDeployingAIAssistSupport deploySupportCfg = null;
            if (standalone.deploySupport instanceof DeploySupportOn deployOn) {
                try {
                    deploySupportCfg = deployOn.getDeploySupportCfg();
                } catch (IllegalStateException e) {
                    msgHandler.addFieldError(context, KEY_FIELD_DEPLOY_SUPPORT, e.getMessage());
                    return false;
                }
                JobManagerAddress jmAddr = standalone.getClusterCfg().getJobManagerAddress();
                if (!StringUtils.equals(jmAddr.host, deploySupportCfg.getHost())
                        || jmAddr.port != deploySupportCfg.port.intValue()) {
                    msgHandler.addFieldError(context, KEY_FIELD_DEPLOY_SUPPORT,
                            "deploySupport 中的 host/port 必须与 flinkCluster 的 JobManager 地址一致："
                                    + jmAddr.host + ":" + jmAddr.port);
                    return false;
                }
            }

            // ② 连通性探测（保存链路走 FIRST_VALIDATE 只进本方法，verify 是「校验」按钮通道不触发部署）
            try {
                standalone.checkUseable(null, false, -1);
                return true;
            } catch (TisException e) {
                boolean lossOfContact = e.errCode
                        .map((ec) -> ec.getCode() == TisException.ErrorCode.FLINK_INSTANCE_LOSS_OF_CONTACT)
                        .orElse(false);
                // 说明远端flink 端口：8081还没有启动，或许是压根没有部署，或许是部署了而还没有启动都有可能
                if (!lossOfContact || deploySupportCfg == null) {
                    // deploySupport=off 或非失联类错误：保持原行为，flinkCluster 字段报错
                    msgHandler.addFieldError(context, KEY_FIELD_FLINK_CLUSTER, e.getMessage());
                    return false;
                }

                // ③ 自动部署兜底：环境不支持（Windows / remote 模式环境校验不过）直接拦截
                if (!deploySupportCfg.environmentSupport()) {
                    msgHandler.addFieldError(context, KEY_FIELD_DEPLOY_SUPPORT,
                            "当前环境不支持自动部署flink standalone集群");
                    return false;
                }
                logger.info("flinkCluster:{} unreachable, try auto deploy support before save"
                        , standalone.flinkCluster);
                try {
                    // 幂等（服务已存活则复用现有集群）；部署完成原 flinkCluster 地址即存活
                    deploySupportCfg.startProcess();
                } catch (Exception deployErr) {
                    msgHandler.addFieldError(context, KEY_FIELD_DEPLOY_SUPPORT,
                            "自动部署flink standalone集群失败：" + deployErr.getMessage());
                    logger.error(deployErr.getMessage(), deployErr);
                    return false;
                }

                // ④ 部署完成后复检：通了才算校验成功
                try {
                    standalone.checkUseable(null, false, -1);
                    return true;
                } catch (TisException recheckErr) {
                    msgHandler.addFieldError(context, KEY_FIELD_FLINK_CLUSTER,
                            "自动部署完成但flinkCluster仍无法连接：" + recheckErr.getMessage());
                    return false;
                }
            }
        }

        @Override
        public Optional<DescribableJSON<ParamsConfig>> getAIAssistSupport() {
            IPluginStore<StandaloneFlinkDeployingAIAssistSupport> aiAssistSupport
                    = StandaloneFlinkDeployingAIAssistSupport.getTargetPluginStore(StandaloneFlinkDeployingAIAssistSupport.KEY_IDENTITY_NAME);
            StandaloneFlinkDeployingAIAssistSupport flinkDeployingAIAssistSupport = new StandaloneFlinkDeployingAIAssistSupport();
            for (StandaloneFlinkDeployingAIAssistSupport assistSupport : aiAssistSupport.getPlugins()) {
                if (StringUtils.equals(assistSupport.name, StandaloneFlinkDeployingAIAssistSupport.KEY_IDENTITY_NAME)) {
                    flinkDeployingAIAssistSupport = assistSupport;
                }
            }
            DescribableJSON<ParamsConfig> result = new DescribableJSON<>(
                    Objects.requireNonNull(flinkDeployingAIAssistSupport, "flinkDeployingAIAssistSupport can not be null")
                    , new StandaloneFlinkDeployingAIAssistSupport.DefaultDesc());
            return Optional.of(result);
        }
    }
}
