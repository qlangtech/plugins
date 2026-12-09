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

import java.time.Duration;

/**
 * 启用态的模块自动刷新配置。
 *
 * <p><b>类名保留</b>：XStream 按类 FQCN 落盘，本类是原单类时代的名字，
 * 存量模块 XML 里「启用自动刷新」的元素就是它，改名会让旧配置加载失败。
 *
 *
 * {@link AutoRefreshConfigOff}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 * @see AutoRefreshConfigOff
 */
public class AutoRefreshConfig extends ModuleAutoRefreshConfig {

    private static final long serialVersionUID = 1L;

    /**
     * 自动刷新的时间间隔。对标 Palantir「Minimum seconds between refresh」：
     * 两次刷新之间的<b>最小</b>间隔，不影响首次刷新延迟；Palantir 当前最频繁档位
     * 为 10 秒（服务稳定性保护），本工程未强制下限，但配置过小的值同样要考虑
     * 数据加载量放大带来的成本。
     */
    @FormField(ordinal = 0, type = FormFieldType.DURATION_OF_SECOND)
    public Duration intervalSeconds;

    /**
     * 是否允许终端用户在会话内暂停/恢复自动刷新的生效。对标 Palantir
     * 「Control auto-refresh updates with events」（Enable/Disable auto-refresh
     * updates 模块事件，典型载体是 Button Group widget 的按钮）：置 {@code true}
     * 时前端才渲染/绑定这类控制入口。
     */
    @FormField(ordinal = 1, type = FormFieldType.ENUM)
    public Boolean allowUserControl = true;



    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        @Override
        public String getDisplayName() {
            return "Auto Refresh";
        }

        @Override
        public String shortComment() {
            return "定时自动刷新";
        }
    }
}
