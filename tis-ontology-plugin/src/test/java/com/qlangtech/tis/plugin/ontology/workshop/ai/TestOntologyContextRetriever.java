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
import com.qlangtech.tis.plugin.ontology.graphrag.LinkerInfo;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalOptions;
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.List;
import java.util.function.Consumer;

/**
 * step-06: OntologyContextRetriever 测试（Mock GraphRAGService）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestOntologyContextRetriever {

    private static RetrievalResult hitResult() {
        return new RetrievalResult(
                "## ObjectType: Order（订单）\n- order_id (STRING, 主键)\n- amount (DOUBLE)",
                List.of("Order", "Customer"),
                List.of(new LinkerInfo("order_linker", "LINKED_TO", "MANY_TO_ONE", "Order", "customer_id", "Customer", "customer_id")),
                List.of("订单"));
    }

    @Test
    public void testRetrieveHit() {
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(hitResult());

        OntologyContextRetriever retriever = new OntologyContextRetriever(mockService);
        RetrievalResult result = retriever.retrieve("order_domain", "我想创建订单报表");

        Assert.assertEquals(2, result.objectTypes().size());
        Assert.assertTrue(result.objectTypes().contains("Order"));
    }

    @Test
    public void testRetrieveParams() {
        // 验证 RetrievalOptions 按设计值下发 (10, 2, 4000, true)
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(hitResult());

        OntologyContextRetriever retriever = new OntologyContextRetriever(mockService);
        retriever.retrieve("order_domain", "需求描述");

        ArgumentCaptor<RetrievalOptions> optsCaptor = ArgumentCaptor.forClass(RetrievalOptions.class);
        Mockito.verify(mockService).retrieve(Mockito.eq("order_domain"),
                Mockito.eq("需求描述"), optsCaptor.capture());

        RetrievalOptions opts = optsCaptor.getValue();
        Assert.assertEquals(10, opts.topKSeeds());
        Assert.assertEquals(2, opts.maxHops());
        Assert.assertEquals(4000, opts.tokenBudget());
        Assert.assertTrue(opts.includeValueExamples());
    }

    @Test
    public void testRetrieveBlankParams() {
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        OntologyContextRetriever retriever = new OntologyContextRetriever(mockService);

        try {
            retriever.retrieve("", "需求");
            Assert.fail("blank domainId 应抛 IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            // expected
        }
        try {
            retriever.retrieve("domain", "  ");
            Assert.fail("blank requirement 应抛 IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            // expected
        }
        Mockito.verifyNoInteractions(mockService);
    }

    @Test
    public void testRetrieveMiss_FailFast() {
        // 空结果场景：promptContext 为空
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(new RetrievalResult("", List.of(), List.of(), List.of()));

        OntologyContextRetriever retriever = new OntologyContextRetriever(mockService);
        try {
            retriever.retrieve("order_domain", "不存在的实体");
            Assert.fail("空结果应抛 MissingOntologyException");
        } catch (MissingOntologyException e) {
            Assert.assertTrue("异常消息应含域 id", e.getMessage().contains("order_domain"));
            Assert.assertTrue("异常消息应引导先定义本体", e.getMessage().contains("define the relevant entities"));
        }

        // null 结果同样 fail fast
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(null);
        try {
            retriever.retrieve("order_domain", "不存在的实体");
            Assert.fail("null 结果应抛 MissingOntologyException");
        } catch (MissingOntologyException e) {
            // expected
        }
    }

    @Test
    public void testRetrieveMissObjectTypesOnly() {
        // promptContext 非空但 OT 清单为空 —— 同视为未命中
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(new RetrievalResult("仅命中术语", List.of(), List.of(), List.of("术语")));

        OntologyContextRetriever retriever = new OntologyContextRetriever(mockService);
        try {
            retriever.retrieve("order_domain", "需求");
            Assert.fail("OT 清单为空应抛 MissingOntologyException");
        } catch (MissingOntologyException e) {
            // expected
        }
    }

    @Test
    public void testToPromptSection() {
        OntologyContextRetriever retriever = new OntologyContextRetriever(Mockito.mock(GraphRAGService.class));
        RetrievalResult result = hitResult();

        String section = retriever.toPromptSection(result);
        Assert.assertTrue("应含复用指令", section.contains("必须复用"));
        Assert.assertTrue("应含禁止新建指令", section.contains("禁止新建"));
        Assert.assertTrue("应包含 GraphRAG promptContext 原文", section.contains("## ObjectType: Order"));

        Assert.assertEquals(List.of("Order", "Customer"), retriever.hitObjectTypes(result));
    }

    @Test
    public void testToPromptSection_DefensiveBranch() {
        OntologyContextRetriever retriever = new OntologyContextRetriever(Mockito.mock(GraphRAGService.class));
        RetrievalResult empty = new RetrievalResult("", List.of(), List.of(), List.of());
        try {
            retriever.toPromptSection(empty);
            Assert.fail("防御分支应抛 MissingOntologyException");
        } catch (MissingOntologyException e) {
            // expected
        }
    }

    @Test
    public void testGraphEnsureInvokedBeforeRetrieve() {
        // 域图懒就绪守卫：参数校验通过后、检索前被调用，且收到 domain id
        @SuppressWarnings("unchecked")
        Consumer<String> mockEnsure = Mockito.mock(Consumer.class);
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(hitResult());

        OntologyContextRetriever retriever = new OntologyContextRetriever(mockService, mockEnsure);
        retriever.retrieve("order_domain", "需求描述");

        InOrder inOrder = Mockito.inOrder(mockEnsure, mockService);
        inOrder.verify(mockEnsure).accept("order_domain");
        inOrder.verify(mockService).retrieve(Mockito.eq("order_domain"),
                Mockito.eq("需求描述"), Mockito.any(RetrievalOptions.class));

        // 参数校验未过时守卫不得被触碰（1 参构造的 no-op 守卫由既有用例覆盖）
        OntologyContextRetriever strictRetriever = new OntologyContextRetriever(mockService, mockEnsure);
        try {
            strictRetriever.retrieve("", "需求");
            Assert.fail("blank domainId 应抛 IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            // expected
        }
        Mockito.verifyNoMoreInteractions(mockEnsure);
    }

    @Test
    public void testGraphEnsureFailurePropagates() {
        // 守卫异常不吞：直接传播（Neo4j 真坏了 fail fast 暴露真实原因），且不再触碰检索
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        OntologyContextRetriever retriever = new OntologyContextRetriever(mockService, (d) -> {
            throw new IllegalStateException("neo4j broken");
        });

        try {
            retriever.retrieve("order_domain", "需求描述");
            Assert.fail("守卫异常应向上传播");
        } catch (IllegalStateException e) {
            Assert.assertEquals("neo4j broken", e.getMessage());
        }
        Mockito.verifyNoInteractions(mockService);
    }
}
