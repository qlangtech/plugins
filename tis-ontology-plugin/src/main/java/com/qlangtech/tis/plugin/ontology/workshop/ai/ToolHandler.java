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

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.aiagent.llm.LLMTool;
import com.qlangtech.tis.trigger.util.JsonUtil;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Objects;

/**
 * step-11: 选型轮两个 tool（get_widget_schema / get_variable_schema）的执行逻辑，
 * 供 step-12 选型循环（{@code WorkshopAIGenerator}）调用。
 *
 * <p>错误处理约定：任何失败（未知 tool 名 / 参数缺失或畸形 / impl 不在清单内
 * 导致 {@link ComponentSchemaRegistry} 抛异常）一律转译为
 * {@code {"error": ...}} 文本回喂模型，让模型自行纠正——一次畸形调用
 * 不打断整个选型循环。
 *
 * <p>工具入参统一为 {@code impl}（与 {@link com.qlangtech.tis.aiagent.plan.DescribableImpl}
 * 的 impl 键一致，prompt 中已约定模型回传 FQCN），
 * {@link #toolDefinitions()} 声明必须与 prompt 工具段（PromptBuilder）
 * 的名称、参数名逐字一致。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class ToolHandler {

    public static final String TOOL_GET_WIDGET_SCHEMA = "get_widget_schema";
    public static final String TOOL_GET_VARIABLE_SCHEMA = "get_variable_schema";

    /** 两 tool 的唯一参数名：组件 impl FQCN */
    public static final String ARG_IMPL = "impl";

    private final ComponentSchemaRegistry schemaRegistry;

    public ToolHandler(ComponentSchemaRegistry schemaRegistry) {
        this.schemaRegistry = Objects.requireNonNull(schemaRegistry, "schemaRegistry can not be null");
    }

    /**
     * 执行 tool 调用，返回喂回模型的文本（JSON 字符串）。
     *
     * <p>成功 → schema JSON 原样返回；任何失败 → {@code {"error": ...}}
     * 文本（不抛异常，模型看到 error 后通常会纠正自己的下一次调用）。
     *
     * @param name          tool 名（模型回传的 function.name）
     * @param argumentsJson function.arguments 原文（JSON 字符串，可能为空串）
     */
    public String executeTool(String name, String argumentsJson) {
        try {
            return switch (name) {
                case TOOL_GET_WIDGET_SCHEMA -> JsonUtil.toString(
                        schemaRegistry.getWidgetSchema(argImpl(argumentsJson)).schema());
                case TOOL_GET_VARIABLE_SCHEMA -> JsonUtil.toString(
                        schemaRegistry.getVariableSchema(argImpl(argumentsJson)).schema());
                default -> errorResult("unknown tool: " + name
                        + ", valid tools: [" + TOOL_GET_WIDGET_SCHEMA + ", " + TOOL_GET_VARIABLE_SCHEMA + "]");
                // 注意：未知 tool 不抛异常——返回错误文本让模型自行纠正，
                // 避免一次畸形调用打断整个循环
            };
        } catch (Exception e) {
            // impl 不在 profile 清单内 → ComponentSchemaRegistry 抛 IllegalArgumentException；
            // 参数缺失 / 畸形 → argImpl 抛 IllegalArgumentException；统一转 error 文本
            return errorResult(StringUtils.defaultIfBlank(e.getMessage(), e.getClass().getName()));
        }
    }

    /**
     * tool 定义（OpenAI function calling 形态），供选型循环注册：
     * {@code params.setTools(ToolHandler.toolDefinitions())}。
     *
     * <p>名称、参数名须与 prompt（PromptBuilder 工具段）逐字一致：
     * {@code get_widget_schema(impl)} / {@code get_variable_schema(impl)}。
     */
    public static List<LLMTool> toolDefinitions() {
        return List.of(
                LLMTool.singleStringParam(TOOL_GET_WIDGET_SCHEMA,
                        "获取指定 Workshop Widget 的完整配置 schema（JSON）。"
                                + "选型前必须先取得所有候选 Widget 的 schema。",
                        ARG_IMPL, "Widget impl FQCN，必须取自上文清单中列出的 Widget impl，禁止杜撰"),
                LLMTool.singleStringParam(TOOL_GET_VARIABLE_SCHEMA,
                        "获取指定 Workshop Variable 类型的完整配置 schema（JSON）。"
                                + "选型前必须先取得所有候选 Variable 的 schema。",
                        ARG_IMPL, "Variable impl FQCN，必须取自上文清单中列出的 Variable impl，禁止杜撰"));
    }

    /**
     * 解析 tool 调用参数，取 impl FQCN。参数名统一为 impl
     * （prompt 中已约定模型回传 FQCN）。
     *
     * @throws IllegalArgumentException arguments 为空 / 非 JSON / 缺 impl 参数
     *                                  （由 {@link #executeTool} 捕获转 error 文本）
     */
    private String argImpl(String argumentsJson) {
        if (StringUtils.isBlank(argumentsJson)) {
            throw new IllegalArgumentException("tool arguments is blank, expect {\""
                    + ARG_IMPL + "\": \"<impl FQCN>\"}");
        }
        JSONObject args;
        try {
            args = JSON.parseObject(argumentsJson);
        } catch (Exception e) {
            throw new IllegalArgumentException("tool arguments is not valid json: " + argumentsJson, e);
        }
        String impl = args.getString(ARG_IMPL);
        if (StringUtils.isBlank(impl)) {
            throw new IllegalArgumentException("missing required argument \"" + ARG_IMPL
                    + "\"(<impl FQCN>), arguments: " + argumentsJson);
        }
        return impl.trim();
    }

    /** 错误结果文本（fastjson 序列化保证 message 中的引号等字符被正确转义） */
    private static String errorResult(String msg) {
        JSONObject error = new JSONObject();
        error.put("error", msg);
        return JsonUtil.toString(error);
    }
}
