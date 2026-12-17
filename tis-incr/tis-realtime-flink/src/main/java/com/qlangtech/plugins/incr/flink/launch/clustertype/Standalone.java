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
import com.qlangtech.tis.extension.AIAssistSupport;
import com.qlangtech.tis.extension.Descriptor;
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

import java.util.ArrayList;
import java.util.List;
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
     * 自动部署兜底：发布 job 时若 flinkCluster 指向的服务不可用，尝试用它自动部署（off=不开启）。
     * 声明类型必须为 {@link ParamsConfig}（执行期约束），实际候选由 {@link #descFilter} 收窄为
     * {@link AIAssistSupport} 族（{@link DeploySupportOff} / {@link StandaloneFlinkDeployingAIAssistSupport}）。
     */
    @FormField(ordinal = 2, validate = {Validator.require})
    public ParamsConfig deploySupport = new DeploySupportOff();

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

    /**
     * deploySupport 字段的候选过滤（{@code fieldExtraDescs.getProp("deploySupport").setDescFilter}
     * 编译的 Groovy 脚本消费）：仅保留 {@link AIAssistSupport} 族候选，
     * 从全量 ParamsConfig descriptor 池中收窄
     */
    public static List<? extends Descriptor> descFilter(List<? extends Descriptor> candidates) {
        List<Descriptor> filtered = new ArrayList<>(candidates.size());
        for (Descriptor candidate : candidates) {
            if (AIAssistSupport.class.isAssignableFrom(candidate.clazz)) {
                filtered.add(candidate);
            }
        }
        return filtered;
    }

    @Override
    protected void beforeDeploy(TargetResName collection) throws Exception {
        try {
            this.checkUseable(collection, false, -1);
        } catch (TisException unavailable) {
            if (this.deploySupport instanceof StandaloneFlinkDeployingAIAssistSupport deploySupport) {
                // 自动部署兜底：幂等（服务已存活则复用现有集群）；部署后原 flinkCluster 地址即存活
                // （一致性校验保证 deploySupport.host/port 与 flinkCluster 地址一致），后续发布流程不变
                logger.info("flinkCluster:{} unreachable, fallback to auto deploy support", this.flinkCluster);
                deploySupport.startProcess();
            } else {
                // off 或其它候选：保持原行为原样抛出
                throw unavailable;
            }
        }
    }

    @TISExtension
    public static class DftDescriptor extends Descriptor<ClusterType> {
        public DftDescriptor() {
            super();
            this.registerSelectOptions(KEY_FIELD_FLINK_CLUSTER, () -> ParamsConfig.getItems(IFlinkCluster.KEY_DISPLAY_NAME));
            // deploySupport 候选收窄为 AIAssistSupport 族（off / 部署支持插件）
            this.fieldExtraDescs.getProp(KEY_FIELD_DEPLOY_SUPPORT).setDescFilter(Standalone.class);
        }

        @Override
        protected boolean verify(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            try {
                Standalone standalone = postFormVals.newInstance();
                standalone.checkUseable(null, false, -1);
            } catch (TisException e) {
                msgHandler.addFieldError(context, KEY_FIELD_FLINK_CLUSTER, e.getMessage());
                return false;
            }
            return true;
        }

        @Override
        protected boolean validateAll(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            if (!this.verify(msgHandler, context, postFormVals)) {
                return false;
            }
            // 一致性校验：deploySupport 的 host/port 必须与 flinkCluster 指向的 JobManager 地址一致
            // （运行期自动部署兜底依赖该约定：部署完成后原 flinkCluster 地址即存活）
            Standalone standalone = postFormVals.newInstance();
            if (standalone.deploySupport instanceof StandaloneFlinkDeployingAIAssistSupport deploySupport) {
                JobManagerAddress jmAddr = standalone.getClusterCfg().getJobManagerAddress();
                if (!StringUtils.equals(jmAddr.host, deploySupport.host)
                        || jmAddr.port != deploySupport.port.intValue()) {
                    msgHandler.addFieldError(context, KEY_FIELD_DEPLOY_SUPPORT,
                            "deploySupport 中的 host/port 必须与 flinkCluster 的 JobManager 地址一致："
                                    + jmAddr.host + ":" + jmAddr.port);
                    return false;
                }
            }
            return true;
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
