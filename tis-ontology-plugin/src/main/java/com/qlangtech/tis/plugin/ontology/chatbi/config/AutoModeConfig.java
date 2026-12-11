/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a copy of the
 * License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology.chatbi.config;

import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIResult;
import com.qlangtech.tis.plugin.ontology.chatbi.ExecutionContext;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.EscalationChatBIExecutor;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.ReactChatBIExecutor;

import java.util.Objects;

/**
 * Auto 模式（07a §3.2）：pipeline 优先 + 失败升级，agent 预算继承 React
 * （升级复用同一套预算）。生产默认。
 *
 * <p>
 * <b>具体类继承具体类</b>（{@code AutoModeConfig extends ReactModeConfig}）——
 * 该 Describable 形态已由 spike 测试 {@code TestExecutionModeSpikeConcreteExtendsConcrete}
 * 4/4 验证（候选按 isAssignableFrom 齐全、json 父→子合并语义正确，tis-solr 8536b59c1）。
 * 自有 json（AutoModeConfig.json）可覆盖预算参数 dftVal。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class AutoModeConfig extends ReactModeConfig {

    // P2 预分流等 auto 私有开关将来落在这里（如 weakSignalPreRoute，默认 false，07a §3.6.3）

    @Override
    public ChatBIResult execute(ExecutionContext ctx) {
        // 服务引用存于继承的 React 字段（ReactServices 类型）；升级编排需要 Combined 级
        // （同时驱动 Pipeline 与 React），在此收窄——装配方（DefaultChatBIService）同时实现两接口
        Objects.requireNonNull(this.chatBIService,
                "chatBIService can not be null, shall be wired by EnableChatBI.getChatBIService()");
        if (!(this.chatBIService instanceof EscalationChatBIExecutor.CombinedChatBIServices combined)) {
            throw new IllegalStateException("AutoModeConfig requires CombinedChatBIServices (pipeline+react), got: "
                    + this.chatBIService.getClass().getName());
        }
        // 内部复用 Pipeline/React 两个执行器（组合复用，继承树只表达判别——07a §3.2 边界）
        return EscalationChatBIExecutor.INSTANCE.execute(ctx, combined);
    }

    @Override
    public String modeToken() {
        return ChatBIResult.MODE_AUTO;
    }

    @TISExtension
    public static class DftDesc extends Descriptor<AutoModeConfig> implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "Auto";
        }

        @Override
        public String shortComment() {
            return "先流水线，校验失败后升级多轮推理（推荐）";
        }
    }
}
