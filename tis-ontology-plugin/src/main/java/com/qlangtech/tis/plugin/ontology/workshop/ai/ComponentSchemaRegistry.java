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

import com.qlangtech.tis.aiagent.llm.ITISJsonSchema;
import com.qlangtech.tis.aiagent.plan.DescribableImpl;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ActionType;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.util.DescriptorsJSONForAIPrompt;
import com.qlangtech.tis.util.DescriptorsMeta;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 组件 Schema 注册表 —— 按 impl FQCN 获取 Widget / Variable 的完整配置 schema
 * （{@link DescriptorsJSONForAIPrompt#desc} 封装 + 进程级缓存）。
 *
 * <p>产出的 {@link ITISJsonSchema} 是 LLM structured output 的约束原料：
 * 含 {@code impl}（const 约束）+ {@code vals}（全部 {@code @FormField} 的
 * 类型 / help / dftVal / enum 约束），正是生成轮 chatJson 需要的形态。
 *
 * <p>{@link DescribableImpl} 真实构造（LLMProviderTest 范式）：
 * {@code new DescribableImpl(extendPointClass, Optional.of(endType))} + {@code addImpl(FQCN)}；
 * 不存在单参构造。
 *
 * <p>impl 不存在 / descriptor 未安装时 {@code desc()} 内部抛异常，本类转译为
 * 携带 impl 名的 {@link IllegalArgumentException}（ToolHandler 层捕获后以
 * error 文本回喂模型）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class ComponentSchemaRegistry {

    private final Map<String, ITISJsonSchema> widgetCache = new ConcurrentHashMap<>();
    private final Map<String, ITISJsonSchema> variableCache = new ConcurrentHashMap<>();
    private volatile ITISJsonSchema actionTypeSchema;

    /**
     * ActionType 行 schema（step-16.5）：固定取 ObjectActionType 这一个 impl。
     *
     * <p>嵌套多态 schema 由 {@link DescriptorsJSONForAIPrompt} 递归生成
     * （objectRule → propertyMappings（type-13 数组）→ source 三态 oneOf），
     * 生成轮 chatJson 用它约束 LLM 只出浅层 JSON；线格式由
     * {@code FlatJsonToTisConverter} 还原（type-13 数组分支 step-13 已铺）。
     */
    public ITISJsonSchema getActionTypeSchema() {
        ITISJsonSchema schema = this.actionTypeSchema;
        if (schema == null) {
            synchronized (this) {
                if (this.actionTypeSchema == null) {
                    DescribableImpl pluginImpl = new DescribableImpl(ActionType.class, Optional.empty());
                    pluginImpl.addImpl("com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType");
                    this.actionTypeSchema = loadSchema(pluginImpl,
                            "com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType");
                }
                schema = this.actionTypeSchema;
            }
        }
        return schema;
    }

    /**
     * 获取 Widget 的完整配置 schema（缓存）。
     *
     * @param implFqcn Widget 实现类 FQCN（如
     *                 {@code com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget}）
     */
    public ITISJsonSchema getWidgetSchema(String implFqcn) {
        Objects.requireNonNull(implFqcn, "implFqcn can not be null");
        return widgetCache.computeIfAbsent(implFqcn, impl -> {
            DescribableImpl pluginImpl = new DescribableImpl(IWorkshopWidget.class, Optional.empty());
            pluginImpl.addImpl(impl);
            return loadSchema(pluginImpl, impl);
        });
    }

    /**
     * 获取 Variable 子类的完整配置 schema（缓存）。
     *
     * @param implFqcn Variable 子类 FQCN（如
     *                 {@code com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable}）
     */
    public ITISJsonSchema getVariableSchema(String implFqcn) {
        Objects.requireNonNull(implFqcn, "implFqcn can not be null");
        return variableCache.computeIfAbsent(implFqcn, impl -> {
            DescribableImpl pluginImpl = new DescribableImpl(WorkshopVariable.class, Optional.empty());
            pluginImpl.addImpl(impl);
            return loadSchema(pluginImpl, impl);
        });
    }

    private ITISJsonSchema loadSchema(DescribableImpl pluginImpl, String impl) {
        try {
            Pair<DescriptorsMeta, DescriptorsJSONForAIPrompt> pair //
                    = DescriptorsJSONForAIPrompt.desc(pluginImpl);
            return pair.getLeft().getFirstPluginJsonSchema();
        } catch (Exception e) {
            throw new IllegalArgumentException(
                    "Failed to load plugin schema, impl not installed or invalid: " + impl
                            + " (" + e.getMessage() + ")", e);
        }
    }
}
