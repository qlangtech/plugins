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
package com.qlangtech.tis.plugin.ontology.workshop;

import com.qlangtech.tis.util.PartialSettedPluginContext;

import java.util.ArrayList;
import java.util.List;

/**
 * step-20 端点测试用的 {@link PartialSettedPluginContext} 子类：覆盖
 * {@code addErrorMessage} 收集消息供参数校验路径断言。不能自指填充
 * {@code setTargetRuntimeContext(this)}——addErrorMessage 委托 messageHandler
 * 即自身，无限递归 StackOverflow。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
class CollectingPluginContext extends PartialSettedPluginContext {

    final List<String> errorMessages = new ArrayList<>();

    @Override
    public void addErrorMessage(com.alibaba.citrus.turbine.Context context, String msg) {
        this.errorMessages.add(msg);
    }
}
