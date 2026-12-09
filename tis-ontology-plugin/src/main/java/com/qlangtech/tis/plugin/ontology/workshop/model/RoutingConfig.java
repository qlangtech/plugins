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

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;

/**
 * 启用态的模块路由配置。
 *
 * <p><b>类名保留</b>：XStream 按类 FQCN 落盘，本类是原单类时代的名字，
 * 存量模块 XML 里「启用路由」的元素就是它，改名会让旧配置加载失败。
 *
 * <p>原 {@code enabled} 字段降级为兼容字段：仅用于读取存量 XML 中的关闭态
 * （{@code enabled=false} 由 {@link #readResolve()} 归一成 {@link RoutingConfigOff}），
 * 不再是 {@code @FormField}，新表单不再出现开关。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 * @see RoutingConfigOff
 */
public class RoutingConfig extends ModuleRoutingConfig {

    private static final long serialVersionUID = 1L;

    /**
     * 存量兼容字段（见类注释）：新实例恒为 {@code true}，持久化时也写 {@code true}，
     * 只有从存量 XML 反序列化出 {@code false} 时才会在 {@link #readResolve()} 里翻转成 Off。
     */
    private Boolean enabled = true;

    /**
     * 自定义的 URL 路由规则，例如：{@code /workshop/:moduleId}。
     *
     * <p>本工程的扩展配置 —— Palantir 原生路由没有「模式」概念（它写的是标准
     * 模块 URL + 页面段 + 变量查询参数，见模块侧 {@code WorkshopModule#routingConfig}
     * 的注释），此处的模式模板供 TIS 前端生成/匹配自定义路由地址用。
     */
    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT)
    public String urlPattern;

    /**
     * 存量「enabled=false」的关闭态归一成 Off 子类（机制见
     * {@code PluginStore} load 链路对 readResolve 的处理）。
     */
    private Object readResolve() {
        if (this.enabled == null || !this.enabled) {
            return new RoutingConfigOff();
        }
        return this;
    }

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        @Override
        public String getDisplayName() {
            return "Routing";
        }

        @Override
        public String shortComment() {
            return "自定义 URL 路由";
        }
    }
}
