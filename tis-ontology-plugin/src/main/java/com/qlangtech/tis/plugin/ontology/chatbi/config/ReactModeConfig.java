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
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.chatbi.ChatBIResult;
import com.qlangtech.tis.plugin.ontology.chatbi.ExecutionContext;
import com.qlangtech.tis.plugin.ontology.chatbi.ExecutionModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.execute.ReactChatBIExecutor;

import java.util.Objects;

/**
 * 受限 ReAct 模式（07a §3.2）：agent 预算三参数。
 * 直接进 ReAct 循环——调试/评估 agent 路径用；生产默认走 Auto。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class ReactModeConfig extends ExecutionModeConfig {

    /** agent 最大轮次（一次 LLM 决策 + 一次工具执行 = 一轮），硬上界（对齐 auto-ontology 24，TIS 取保守值） */
    @FormField(type = FormFieldType.INT_NUMBER, ordinal = 1, validate = {Validator.require, Validator.integer})
    public Integer maxAgentTurns;          // dft 6

    /** agent 单次 run_sql+submit 合计最大次数，防止「无限试错」（对齐 auto-ontology 10） */
    @FormField(type = FormFieldType.INT_NUMBER, ordinal = 2, validate = {Validator.require, Validator.integer})
    public Integer maxSqlRuns;             // dft 5

    /** 工具观察结果注入 prompt 前的字符截断（对齐 auto-ontology 8000） */
    @FormField(type = FormFieldType.INT_NUMBER, ordinal = 3, validate = {Validator.require, Validator.integer})
    public Integer observationMaxChars;    // dft 8000

    @Override
    public ChatBIResult execute(ExecutionContext ctx) {
        Objects.requireNonNull(this.chatBIService,
                "chatBIService can not be null, shall be wired by EnableChatBI.getChatBIService()");
        return ReactChatBIExecutor.INSTANCE.execute(ctx, this.chatBIService, null);
    }

    /**
     * 宿主服务引用：装配期由 DefaultChatBIService 回填（与 PipelineModeConfig 同机制）。
     * protected：子类 AutoModeConfig 的 execute 收窄为 Combined 级使用。
     */
    protected transient ReactChatBIExecutor.ReactServices chatBIService;

    public void setChatBIService(ReactChatBIExecutor.ReactServices chatBIService) {
        this.chatBIService = chatBIService;
    }

    // ===================================================================
    //  预算参数 getter（json dftVal 兜底，物化完整子树约定）
    // ===================================================================

    public int getMaxAgentTurns() {
        return maxAgentTurns != null ? maxAgentTurns : 6;
    }

    public int getMaxSqlRuns() {
        return maxSqlRuns != null ? maxSqlRuns : 5;
    }

    public int getObservationMaxChars() {
        return observationMaxChars != null ? observationMaxChars : 8000;
    }

    /**
     * 模式标识（SSE/trace 协议字段，07a §3.7）
     */
    public String modeToken() {
        return ChatBIResult.MODE_REACT;
    }

    @TISExtension
    public static class DftDesc extends Descriptor<ReactModeConfig> implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "ReAct";
        }

        @Override
        public String shortComment() {
            return "受限 ReAct：模型自主多轮检索/改写";
        }
    }
}
