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
package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.llm.FlatJsonToTisConverter;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.AttrValMap;
import org.apache.commons.lang3.StringUtils;

import java.util.Objects;
import java.util.Optional;

/**
 * step-13: 「LLM JSON → Describable 实例」单实例创建管线封装。
 *
 * <p>管线全链路已被 LLMProviderTest 钉死（assertAttribture）：
 * <pre>
 * LLM 响应 JSON（扁平：{impl, vals:{field: plainValue}}）
 *   → {@link FlatJsonToTisConverter#convert}（还原深层 POST 线格式：
 *     叶子包 _primaryVal / 单多态包 descVal / type-13 数组包 descVal.vals 行键表）
 *   → {@link AttrValMap#parseDescribableMap}
 *   → {@link AttrValMap#createDescribable}
 *   → {@link Descriptor.ParseDescribable#getInstance()} 实例
 * </pre>
 *
 * <p><b>禁止在本类手写 {impl, vals} 反射装配</b>——一切实例构造必须走既有转换链，
 * 规避 GET/POST 线格式互逆、type-13 vals 形态等已知坑（转换链内部处理）。
 *
 * <p>调用方（step-16 生成轮）负责：chatJson(schema, prompt) → 得到 JSON 文本 →
 * {@link #build(String, Class)} → 实例。本类不执行表单校验（require / identity 等
 * 由 step-14/15 的 ConfigValidator 负责），只做类型断言。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class PluginInstanceBuilder {

    /** createDescribable 用的控制上下文名（日志定位用） */
    public static final String CTX_NAME_AI_WORKSHOP_GEN = "ai-workshop-gen";

    /**
     * 从 LLM 回答原文构建插件实例（容忍 markdown 代码块包裹）。
     *
     * @param llmJsonOutput LLM 回答原文（扁平 {impl, vals} JSON）
     * @param expectType    期望的实例类型（防模型选错 impl 时静默返回异类实例）
     * @throws GenerationException JSON 非法 / 转换链失败 / 产出类型与期望不符
     */
    public <T extends Describable> T build(String llmJsonOutput, Class<T> expectType) {
        JSONObject raw;
        try {
            raw = LLMProvider.parseJsonObjectFromLLMResponse(llmJsonOutput);
        } catch (Exception e) {
            throw new GenerationException("AI 生成配置不是合法 JSON: "
                    + StringUtils.abbreviate(llmJsonOutput, 200), e);
        }
        return this.build(raw, expectType);
    }

    /**
     * 从已解析的扁平 JSON 构建插件实例（round-trip 测试与调用方共用入口）。
     */
    public <T extends Describable> T build(JSONObject flatJson, Class<T> expectType) {
        Objects.requireNonNull(flatJson, "flatJson can not be null");
        Objects.requireNonNull(expectType, "expectType can not be null");

        final Object instance;
        try {
            AttrValMap attrValMap = AttrValMap.parseDescribableMap(Optional.empty(),
                    FlatJsonToTisConverter.convert(flatJson));
            instance = attrValMap.createDescribable(
                    IControlMsgHandler.namedContext(CTX_NAME_AI_WORKSHOP_GEN),
                    new DefaultContext()).getInstance();
        } catch (GenerationException e) {
            throw e;
        } catch (Exception e) {
            // 转换链失败（impl 不可达 / 线格式形态错 / 字段类型不匹配）——明确抛，不静默
            throw new GenerationException("AI 生成配置构建插件实例失败 (impl="
                    + flatJson.getString(AttrValMap.PLUGIN_EXTENSION_IMPL) + "): " + e.getMessage(), e);
        }

        if (!expectType.isInstance(instance)) {
            throw new GenerationException("类型不符: 期望 " + expectType.getName()
                    + " 实际 " + instance.getClass().getName());
        }
        return expectType.cast(instance);
    }
}
