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
import com.qlangtech.tis.plugin.ontology.graphrag.RetrievalResult;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;

/**
 * step-10: PromptBuilder 测试（Mock retriever / collectors）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestPromptBuilder {

    private static final String DOMAIN = "order_domain";
    private static final String REQUIREMENT = "我想创建订单系统的可视化报表";

    private static RetrievalResult hitResult() {
        return new RetrievalResult(
                "## ObjectType: Order（订单）\n- order_id (STRING, 主键)\n- amount (DOUBLE)",
                List.of("Order", "Customer"),
                List.of(new LinkerInfo("l", "LINKED_TO", "MANY_TO_ONE", "Order", "cid", "Customer", "cid")),
                List.of("订单"));
    }

    private static PromptBuilder newBuilder(GraphRAGService mockService) {
        return new PromptBuilder(
                new OntologyContextRetriever(mockService),
                new WidgetProfileCollector() {
                    @Override
                    public List<WidgetProfile> collect() {
                        return List.of(new WidgetProfile(
                                "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget",
                                "Object Table", "core-display", "以表格形式展示对象列表"));
                    }
                },
                new VariableProfileCollector() {
                    @Override
                    public List<VariableProfile> collect() {
                        return List.of(new VariableProfile(
                                "com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable",
                                VariableType.OBJECT_SET, "对象集合变量", "对象集合类型参数"));
                    }
                });
    }

    @Test
    public void testBuildSelectionPrompt() {
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(hitResult());

        PromptBuilder.SystemPromptBundle bundle = newBuilder(mockService)
                .buildSelectionPrompt(DOMAIN, REQUIREMENT);

        String prompt = bundle.getPrompt();

        // 角色与任务
        Assert.assertTrue("应含角色定义", prompt.contains("TIS Workshop 配置生成专家"));
        // GraphRAG 原文 + 复用指令
        Assert.assertTrue("应含本体上下文原文", prompt.contains("## ObjectType: Order"));
        Assert.assertTrue("应含复用指令", prompt.contains("必须复用"));
        Assert.assertTrue("应含禁止新建指令", prompt.contains("禁止新建"));
        // widget profile
        Assert.assertTrue("应含 widget profile",
                prompt.contains("com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget"));
        // variable profile + 绑定角色
        Assert.assertTrue("应含 variable profile",
                prompt.contains("com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable"));
        Assert.assertTrue("应含 OBJECT_SET 绑定角色", prompt.contains("OBJECT_SET：对象集合"));
        // 绑定类型契约（step-15 核对纠正：图表数据源在 ChartLayer.dataSourceVar 且为 OBJECT_SET；
        // Timeline 多图层改造后数据源/选中写回都在图层上，也只接受 OBJECT_SET）
        Assert.assertTrue("应含表格/列表绑定契约",
                prompt.contains("ObjectTableWidget.objectSetVar / ObjectListWidget.objectSetVar ← OBJECT_SET"));
        Assert.assertTrue("应含图表绑定契约",
                prompt.contains("ChartXYWidget.layers[].dataSourceVar ← OBJECT_SET"));
        Assert.assertTrue("应含过滤器绑定契约",
                prompt.contains("FilterListWidget.filterOutputVar ← OBJECT_SET_FILTER"));
        Assert.assertTrue("应含时间线数据源绑定契约",
                prompt.contains("TimelineWidget.layers[].dataSourceVar ← OBJECT_SET"));
        Assert.assertTrue("应含时间线选中写回绑定契约",
                prompt.contains("TimelineWidget.layers[].selectionVar ← OBJECT_SET"));
        Assert.assertFalse("不得再含旧的错误契约（ChartXY ← TIME_SERIES_SET）",
                prompt.contains("ChartXYWidget ← TIME_SERIES_SET"));
        // 结构约束与命名规范
        Assert.assertTrue("应含 {impl, vals} 结构约束", prompt.contains("{impl, vals}"));
        Assert.assertTrue("应含 identity 命名规范", prompt.contains("snake_case"));
        // Action 概念段（v3.1）
        Assert.assertTrue("应含 Action 段", prompt.contains("# Action"));
        Assert.assertTrue("应含 CRUD 意图映射", prompt.contains("录入/新增/创建"));
        Assert.assertTrue("应含单 OT 单规则边界", prompt.contains("单对象类型单规则"));
        // 工具说明
        Assert.assertTrue("应含 widget schema 工具", prompt.contains("get_widget_schema(impl)"));
        Assert.assertTrue("应含 variable schema 工具", prompt.contains("get_variable_schema(impl)"));
        Assert.assertTrue("应含选型前置要求", prompt.contains("选型前必须先取得所有候选组件的 schema"));
        // 输出格式
        Assert.assertTrue("应含输出 JSON 样例", prompt.contains("\"components\""));
        Assert.assertTrue("应含 actions 输出格式", prompt.contains("\"actions\""));
        Assert.assertTrue("应含 actionName 样例", prompt.contains("create_order"));
    }

    @Test
    public void testBundleWhitelists() {
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(hitResult());

        PromptBuilder.SystemPromptBundle bundle = newBuilder(mockService)
                .buildSelectionPrompt(DOMAIN, REQUIREMENT);

        Assert.assertEquals(List.of("com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget"),
                bundle.getWidgetImplWhitelist());
        Assert.assertEquals(List.of("com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable"),
                bundle.getVariableImplWhitelist());
        Assert.assertEquals(List.of("Order", "Customer"), bundle.getReusedObjectTypes());
        Assert.assertNotNull(bundle.getRetrieval());
    }

    @Test
    public void testMissOntology_FailFast() {
        // 空结果：PromptBuilder 内 fail fast（不进 LLM 轮次）
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(new RetrievalResult("", List.of(), List.of(), List.of()));

        try {
            newBuilder(mockService).buildSelectionPrompt(DOMAIN, REQUIREMENT);
            Assert.fail("空本体应抛 MissingOntologyException");
        } catch (MissingOntologyException e) {
            Assert.assertTrue("异常应含域 id", e.getMessage().contains(DOMAIN));
        }

        // blank requirement 拦截
        try {
            newBuilder(mockService).buildSelectionPrompt(DOMAIN, "  ");
            Assert.fail("blank requirement 应抛 IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            // expected
        }
    }

    @Test
    public void testPromptUsesRealImplKeysOnly() {
        // prompt 中的组件标识只有 FQCN impl 键（与工具入参一致），不含枚举名清单键
        GraphRAGService mockService = Mockito.mock(GraphRAGService.class);
        Mockito.when(mockService.retrieve(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(hitResult());

        PromptBuilder.SystemPromptBundle bundle = newBuilder(mockService)
                .buildSelectionPrompt(DOMAIN, REQUIREMENT);
        String prompt = bundle.getPrompt();

        // 工具入参键与清单键一致性：两个工具都以 impl 为参
        // （主工具段 2 处 + widget/variable 清单尾部指引各 1 处 = 4）
        Assert.assertEquals("工具入参名统一为 impl",
                4, prompt.split("get_\\w+_schema\\(impl\\)", -1).length - 1);
    }
}
