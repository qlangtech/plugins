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

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.plugins.incr.flink.launch.TISFlinkCDCStreamFactory;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.coredefine.module.action.IFlinkIncrJobStatus;
import com.qlangtech.tis.coredefine.module.action.TargetResName;
import com.qlangtech.tis.datax.job.ServerLaunchToken;
import com.qlangtech.tis.plugins.flink.client.FlinkClient;
import com.qlangtech.tis.plugins.flink.client.JarSubmitFlinkRequest;
import org.apache.flink.api.common.JobID;
import org.apache.flink.client.program.ClusterClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.function.Consumer;

/**
 * @author: 百岁（baisui@qlangtech.com）
 * @create: 2024-01-19 17:06
 **/
public abstract class AbstractClusterType extends ClusterType {
    protected static final String KEY_FIELD_FLINK_CLUSTER = "flinkCluster";
    private static final Logger logger = LoggerFactory.getLogger(AbstractClusterType.class);

    @Override
    public void removeInstance(TISFlinkCDCStreamFactory factory, TargetResName collection) throws Exception {
        // JobID jobID = getCreatedJobID(collection);
        IFlinkIncrJobStatus<JobID> incrJobStatus = factory.getIncrJobStatus(collection);
        JobID launchJobID = incrJobStatus.getLaunchJobID();
        try {
            if (launchJobID != null) {
                this.createRestClusterClient().cancel(launchJobID);
            }
        } catch (Exception e) {
            logger.warn(e.getMessage());
        }
        this.getLaunchToken(collection).deleteLaunchToken();
    }

    /**
     * @param factory
     * @param collection
     * @param streamUberJar
     * @param requestSetter
     * @param afterSuccess
     * @throws Exception
     */
    public final void deploy(TISFlinkCDCStreamFactory factory, TargetResName collection, File streamUberJar
            , Consumer<JarSubmitFlinkRequest> requestSetter, Consumer<JobID> afterSuccess) throws Exception {

        this.beforeDeploy(collection);

        ServerLaunchToken launchToken = this.getLaunchToken(collection);
        //  launchToken.writeLaunchToken(() -> {

        final ClassLoader currentClassLoader = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(TIS.get().getPluginManager().uberClassLoader);
        try (ClusterClient restClient = createRestClusterClient()) {

            // Validate available slots before deploying the job
//            if (restClient instanceof RestClusterClient) {
//                RestClusterClient<?> restClusterClient = (RestClusterClient<?>) restClient;
//                int requiredSlots = factory.parallelism;
//                logger.info("Validating Flink cluster slots before deploying job: {}, required parallelism: {}",
//                        collection.getName(), requiredSlots);
//                FlinkSlotValidator.validateAvailableSlots(restClusterClient, requiredSlots, collection);
//            } else {
//                logger.warn("Unable to validate slots: restClient is not an instance of RestClusterClient");
//            }

            FlinkClient flinkClient = new FlinkClient();

            JarSubmitFlinkRequest request
                    = JarSubmitFlinkRequest.createFlinkJobRequest(factory, collection, streamUberJar, requestSetter);
            JSONObject clusterMeta = createClusterMeta(restClient);

            JobID jobID = flinkClient.submitJar(restClient, request);
            afterSuccess.accept(jobID);
            launchToken.appendJobNote(clusterMeta);
            // return Optional.of(clusterMeta);
        } finally {
            Thread.currentThread().setContextClassLoader(currentClassLoader);
        }


        // });
    }

    protected abstract JSONObject createClusterMeta(ClusterClient restClient);

    /**
     * 部署前置钩子（{@link #deploy} 入口处调用，两条启动链路均经过此方法）：
     * {@link Standalone} 用作 flinkCluster 服务不可用时的自动部署兜底
     */
    protected void beforeDeploy(TargetResName collection) throws Exception {
    }


}
