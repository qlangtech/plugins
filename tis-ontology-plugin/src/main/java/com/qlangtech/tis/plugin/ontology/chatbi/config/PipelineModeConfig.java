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
import com.qlangtech.tis.plugin.ontology.chatbi.ExecutionModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.PipelineChatBIExecutor;

import java.util.Objects;

/**
 * pipeline 模式（07a §3.2）：固定五步流水线，零专属参数——重试预算等仍由
 * {@link RetryConfig}/{@link ValidationConfig} 承载，各模式共用。
 *
 * <p>
 * M1 阶段为唯一模式（dftVal 默认 Pipeline）；M2 落 ReAct/Auto 子类后前端出现三候选。
 *
 * <p>
 * 执行器无状态单例，宿主服务引用（LLM/校验/执行能力提供方，即
 * {@code DefaultChatBIService}）在装配期注入（非请求期），并发安全。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class PipelineModeConfig extends ExecutionModeConfig {

    @Override
    public ChatBIResult execute(ExecutionContext ctx) {
        Objects.requireNonNull(this.chatBIService,
                "chatBIService can not be null, shall be wired by EnableChatBI.getChatBIService()");
        return PipelineChatBIExecutor.INSTANCE.execute(ctx, this.chatBIService);
    }

    @Override
    public String modeToken() {
        return ChatBIResult.MODE_PIPELINE;
    }

    /**
     * 宿主服务（{@link com.qlangtech.tis.plugin.ontology.chatbi.execute.PipelineChatBIExecutor.PipelineServices}
     * 实现方）：由 EnableChatBI.getChatBIService() 组装 DefaultChatBIService 时回填。
     */
    private transient PipelineChatBIExecutor.PipelineServices chatBIService;

    public void setChatBIService(PipelineChatBIExecutor.PipelineServices chatBIService) {
        this.chatBIService = chatBIService;
    }

    /**
     * descriptor 注册一个不能漏（动态 SPI resolver 链路特性：漏标 = 候选静默缺失，全链无报错）。
     */
    @TISExtension
    public static class DftDesc extends Descriptor<PipelineModeConfig> implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "Pipeline";
        }

        @Override
        public String shortComment() {
            return "固定五步流水线，失败盲重试≤N，延迟最低";
        }
    }
}
