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

import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/**
 * 关闭态的模块路由配置：零字段，「不启用」即本类的全部语义。
 *
 * <p>{@code getDisplayName()} 必须逐字等于 {@link Descriptor#SWITCH_OFF}：
 * 前端拿表单资源里的 {@code dftVal} 与各子类 displayName 比对来选默认项
 * （跨语言约定，由 {@code TestWorkshopModuleConfigPlugins} 钉住）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 * @see RoutingConfig
 */
public class RoutingConfigOff extends ModuleRoutingConfig {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        @Override
        public String getDisplayName() {
            return Descriptor.SWITCH_OFF;
        }

        @Override
        public String shortComment() {
            return "不启用";
        }
    }
}
