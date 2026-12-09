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
package com.qlangtech.tis.plugin.ontology.workshop.model;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

import java.io.Serializable;

/**
 * Workshop Module 的路由配置扩展点。
 *
 * <p>「是否启用」由<b>子类类型</b>承担：{@link RoutingConfig} 表示启用，
 * {@link RoutingConfigOff} 表示不启用 —— 表单上不再出现 {@code enabled} 布尔开关，
 * 用户通过选择 impl 表达开关（与 {@code VariableRoutingConfig} 家族同一套改造范式）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 * @see RoutingConfig
 * @see RoutingConfigOff
 */
public abstract class ModuleRoutingConfig implements Describable<ModuleRoutingConfig>, Serializable {

    private static final long serialVersionUID = 1L;

    public abstract static class BasicDescriptor extends Descriptor<ModuleRoutingConfig> {
    }
}
