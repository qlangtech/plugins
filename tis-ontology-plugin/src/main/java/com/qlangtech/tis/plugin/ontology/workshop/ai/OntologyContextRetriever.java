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

import com.qlangtech.tis.plugin.ontology.graphrag.GraphRAGService;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalOptions;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * 本体上下文检索器 —— Workshop AI 生成服务的 GraphRAG 集成层。
 *
 * <p>职责：
 * <ol>
 *   <li>调用 {@link GraphRAGService#retrieve(String, String, RetrievalOptions)}
 *       检索与用户需求相关的本体子图（ObjectType / Property / Linker / Glossary）</li>
 *   <li>把检索结果转为可拼入 system prompt 的 Markdown 片段，并明确指示
 *       「必须复用已有 identity，禁止新建 ObjectType」（v1 约束）</li>
 *   <li>空结果策略：返回 {@link #retrieve} 抛出 {@link MissingOntologyException}
 *       —— v1 不隐式创建本体，fail fast，提示用户先在本体模块定义实体</li>
 * </ol>
 *
 * <p>{@link RetrievalOptions} 是 record（无 wither），参数按位置构造：
 * {@code (topKSeeds, maxHops, tokenBudget, includeValueExamples)}，
 * defaults() = {@code (5, 2, 3000, false)}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class OntologyContextRetriever {

    /** 检索参数：入口节点放宽到 10、token 预算 4000（纳入整体 prompt 预算估算） */
    private static final RetrievalOptions RETRIEVAL_OPTS //
            = new RetrievalOptions(10, 2, 4000, true);

    private final GraphRAGService graphRAGService;

    /**
     * 域图懒就绪守卫（检索前按 domain 调用）。生产装配传
     * {@code OntologyNeo4jSyncService#ensureDomainGraphPopulated}：增量同步在 Neo4j 启动前
     * 被 {@code OntologySyncQueue} gate 丢弃，存量域图空需检索前补一次 fullRebuild。
     * 图非空时守卫零开销直接返回；异常不吞、直接传播。
     */
    private final Consumer<String> graphEnsure;

    /** 测试便捷构造：守卫 no-op（既有单测 mock 注入，不触碰 Neo4j 单例） */
    public OntologyContextRetriever(GraphRAGService graphRAGService) {
        this(graphRAGService, (d) -> {
        });
    }

    public OntologyContextRetriever(GraphRAGService graphRAGService, Consumer<String> graphEnsure) {
        this.graphRAGService = Objects.requireNonNull(graphRAGService, "graphRAGService can not be null");
        this.graphEnsure = Objects.requireNonNull(graphEnsure, "graphEnsure can not be null");
    }

    /**
     * GraphRAG 检索。命中空子图（promptContext 为空 / 无 OT 命中）时抛
     * {@link MissingOntologyException}。
     *
     * @param ontologyDomainId 本体域 id（向导显式输入，非推导）
     * @param requirementDesc  用户需求描述（作为 NLQ）
     */
    public RetrievalResult retrieve(String ontologyDomainId, String requirementDesc) {
        if (StringUtils.isBlank(ontologyDomainId)) {
            throw new IllegalArgumentException("ontologyDomainId can not be blank");
        }
        if (StringUtils.isBlank(requirementDesc)) {
            throw new IllegalArgumentException("requirementDesc can not be blank");
        }

        // 域图懒就绪：图空且 XML 侧有实体 → fullRebuild 一次（守卫异常直接传播 fail fast）
        this.graphEnsure.accept(ontologyDomainId);

        RetrievalResult result = graphRAGService.retrieve(ontologyDomainId, requirementDesc, RETRIEVAL_OPTS);
        if (result == null
                || StringUtils.isBlank(result.promptContext())
                || result.objectTypes().isEmpty()) {
            throw new MissingOntologyException(ontologyDomainId, requirementDesc);
        }
        return result;
    }

    /**
     * 检索结果转 prompt 片段：GraphRAG 的 promptContext（Markdown）+
     * 「必须复用」指令。
     */
    public String toPromptSection(RetrievalResult result) {
        Objects.requireNonNull(result, "result can not be null");
        if (StringUtils.isBlank(result.promptContext())) {
            // retrieve() 已拦截空结果，此处为防御分支
            throw new MissingOntologyException("n/a", "n/a");
        }
        return """
                以下是本体库中与需求相关的已有定义（对象类型 / 关系 / 术语）。\
                生成配置时**必须复用**这些定义的 identity，禁止新建对象类型（ObjectType）：

                """ + result.promptContext();
    }

    /**
     * 命中并复用的 ObjectType 名清单（供 {@code GenerationResult.reusedObjectTypes}）。
     */
    public List<String> hitObjectTypes(RetrievalResult result) {
        Objects.requireNonNull(result, "result can not be null");
        return result.objectTypes();
    }
}
