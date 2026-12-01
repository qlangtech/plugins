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
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.graphrag.DefaultGraphRAGService;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.ComponentSelection;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GeneratedAction;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GenerationBatch;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.widget.WorkshopWidget;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;

/**
 * step-17: 真实 Provider 端到端冒烟（选型 → 逐实例生成 → 校验通过，<b>内存态不落盘</b>）。
 *
 * <h3>联调环境要求（不满足即 SKIP，SKIP 清单见 step-17-smoke-record.md）</h3>
 * <ol>
 *   <li>可用 LLM Provider（OpenAI 兼容任一，已配置实例）：{@code -Dtis.llm.smoke=true} 显式开启；</li>
 *   <li>已配置本体的 domain（GraphRAG 可命中订单相关 ObjectType）：
 *       {@code -Dtis.ai.smoke.domain=<domainId>} 指定；</li>
 *   <li>（可选）{@code -Dtis.ai.smoke.provider=<identity>} 指定用哪个 Provider，
 *       缺省取 {@code LLMProvider.loadAll} 的第一个。</li>
 * </ol>
 *
 * <h3>场景</h3>
 * <ul>
 *   <li><b>场景 A（最小）</b>："订单列表展示" → 期望 1 变量 + 1 widget；</li>
 *   <li><b>场景 B（组合）</b>："订单列表，可按状态筛选，并查看每日订单金额趋势"
 *       → 期望筛选/趋势相关组件（3 变量 + 3 widget 量级）。</li>
 * </ul>
 *
 * <h3>过程观察点（输出即记录，供 step-22 调优基线）</h3>
 * <ul>
 *   <li>选型轮：tool 调用序列 / 轮数 / 耗时（progress 消息 + SLF4J 日志）；</li>
 *   <li>生成轮：每实例重试次数——进度消息带「（修复 N 轮）」后缀，&gt;0 说明 prompt
 *       或 schema 说明有改进空间；</li>
 *   <li>失败模式归类：JSON 畸形 / 字段幻觉 / identity 不规范 / 绑定错误
 *       （GenerationException 消息自含），当场归入 step-17-smoke-record.md 并微调
 *       PromptBuilder 文本后复跑。</li>
 * </ul>
 *
 * <p><b>结果不落盘</b>：本步只到内存校验通过为止（generateInstances 抛异常即校验未过），
 * 落盘在 step-18。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestRealProviderWorkshopSmoke {

    /** 联调环境总开关（与 step-04 的 TestLLMProviderToolsSmoke 同一flag） */
    private static final String SMOKE_FLAG = "tis.llm.smoke";
    /** 冒烟用本体域 id（GraphRAG 需可命中订单相关 ObjectType） */
    private static final String PROP_DOMAIN = "tis.ai.smoke.domain";
    /** （可选）指定 Provider identity；缺省取 loadAll 第一个 */
    private static final String PROP_PROVIDER = "tis.ai.smoke.provider";

    private static final String REQUIREMENT_A = "订单列表展示";
    private static final String REQUIREMENT_B = "订单列表，可按状态筛选，并查看每日订单金额趋势";

    /** 冒烟用 workshop module 名（上下文铺底用，取值随意但须非空） */
    private static final String SMOKE_MODULE = "smoke_module";

    private final List<String> progressLogs = new ArrayList<>();

    @Before
    public void setUp() {
        // ══ Assume 链 1：总开关（本地无 LLM 环境默认 SKIP，清单见 smoke-record.md）══
        Assume.assumeTrue("联调环境专用（-D" + SMOKE_FLAG + "=true 开启，"
                + "本环境无已配置的 LLM Provider，SKIP 清单见 step-17-smoke-record.md）",
                Boolean.getBoolean(SMOKE_FLAG));

        // ══ Assume 链 2：TIS descriptor 运行期（schema 生成 / collector 依赖）══
        boolean tisReady;
        try {
            DescriptorExtensionList<IWorkshopWidget, ?> list = TIS.get().getDescriptorList(IWorkshopWidget.class);
            tisReady = list != null && !list.isEmpty();
        } catch (Throwable t) {
            tisReady = false;
        }
        Assume.assumeTrue("TIS 运行期不可达（JDK17 需 --add-opens java.base/java.lang=ALL-UNNAMED），跳过", tisReady);

        // 铺 IPluginContext（SELECTABLE schema 生成 / 管线取数依赖线程上下文）
        PartialSettedPluginContext pluginContext = new PartialSettedPluginContext();
        DefaultContext turbieContext = new DefaultContext();
        String domain = System.getProperty(PROP_DOMAIN, "");
        UploadPluginMeta.putPluginMeta(turbieContext, UploadPluginMeta.parse("widget:require,"
                + NAME_ONTOLOGY_DOMAIN + "_" + domain + "," + KEY_WORKSHOP + "_" + SMOKE_MODULE));
        pluginContext.setContext(turbieContext);
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        IPluginContext.setPluginContext(null);
        progressLogs.clear();
    }

    /** 真实装配（与生产 ChatBI 模式一致：provider 注入 + 真实 GraphRAG 单例 + 真实 collector） */
    private WorkshopAIGenerator newRealGenerator() {
        List<LLMProvider> providers = LLMProvider.loadAll(() -> Config.ADMIN_NAME);
        Assume.assumeTrue("当前环境未配置任何 LLM Provider 实例（loadAll 为空），跳过", !providers.isEmpty());

        String pick = System.getProperty(PROP_PROVIDER, "");
        LLMProvider provider = providers.stream()
                .filter((p) -> pick.isEmpty() || pick.equals(p.identityValue()))
                .findFirst()
                .orElse(null);
        Assume.assumeTrue("未找到指定的 Provider（-D" + PROP_PROVIDER + "=" + pick + "），"
                + "已配置清单: " + providers.stream().map(LLMProvider::identityValue)
                .collect(java.util.stream.Collectors.toList()), provider != null);
        System.out.println("SMOKE provider = " + provider.identityValue());

        PromptBuilder promptBuilder = new PromptBuilder(
                new OntologyContextRetriever(DefaultGraphRAGService.getInstance()),
                new WidgetProfileCollector(), new VariableProfileCollector());
        ComponentSchemaRegistry registry = new ComponentSchemaRegistry();
        return new WorkshopAIGenerator(provider, promptBuilder,
                new ToolHandler(registry), registry);
    }

    private ProgressCallback printingProgress() {
        long start = System.currentTimeMillis();
        return (percent, message) -> {
            progressLogs.add(message);
            System.out.println("SMOKE [" + (System.currentTimeMillis() - start) + "ms][" + percent + "%] " + message);
        };
    }

    /** 选型 + 生成 + 观察输出（内存态）；GraphRAG 未命中时按 SKIP 处理 */
    private GenerationBatch runScenario(String scenario, String requirement) {
        String domainId = System.getProperty(PROP_DOMAIN, "");
        Assume.assumeTrue("未指定冒烟 domain（-D" + PROP_DOMAIN + "=<domainId>，"
                + "须为已定义订单相关 ObjectType 且 GraphRAG 可命中的域），跳过场景 " + scenario,
                !domainId.isBlank());

        WorkshopAIGenerator generator = newRealGenerator();
        PromptBuilder.SystemPromptBundle bundle //
                = generator.getPromptBuilder().buildSelectionPrompt(domainId, requirement);

        long start = System.currentTimeMillis();
        ComponentSelection selection;
        try {
            selection = generator.selectComponents(bundle, requirement, printingProgress());
        } catch (MissingOntologyException e) {
            // GraphRAG 未命中：环境问题而非代码问题 → SKIP（清单化）
            Assume.assumeTrue("场景 " + scenario + " SKIP：domain '" + domainId
                    + "' 的本体未被 GraphRAG 命中（" + e.getMessage() + "），请先导入/定义订单相关 ObjectType", false);
            return null; // 不可达
        }
        long selectMs = System.currentTimeMillis() - start;
        System.out.println("SMOKE [" + scenario + "] 选型完成（" + selectMs + "ms）: widgets="
                + selection.widgetImpls() + " variables=" + selection.variableImpls()
                + " actions=" + selection.actionSpecs().size()
                + " reasoning=" + selection.reasoning());

        // 生成（内存态校验通过 = generateInstances 不抛；任何校验失败都以
        // GenerationException 消息呈现 → 归类进 smoke-record.md）
        long genStart = System.currentTimeMillis();
        GenerationBatch batch = generator.generateInstances(selection, requirement,
                bundle.getReusedObjectTypes(), domainId,
                Map.of(), Set.of(), printingProgress());
        long genMs = System.currentTimeMillis() - genStart;

        // ══ 观察输出（成功率 / 重试分布 / 绑定关系 / 耗时 → step-22 基线）══
        System.out.println("SMOKE [" + scenario + "] ===== 生成结果（内存态，未落盘）=====");
        for (WorkshopVariable v : batch.variables()) {
            System.out.println("SMOKE   变量: " + v.getName() + "（" + v.getVariableType() + "）");
        }
        for (GeneratedAction a : batch.actions()) {
            System.out.println("SMOKE   Action: " + a.actionName()
                    + " → OT=" + a.rule().objectTypeReference);
        }
        for (WorkshopWidget w : batch.widgets()) {
            List<ConfigValidator.WidgetBinding> bindings //
                    = ConfigValidator.extractBindings(w.id, w);
            System.out.println("SMOKE   widget: " + w.id + "（" + w.title + "，"
                    + w.getClass().getSimpleName() + "）绑定: " + bindings);
        }
        System.out.println("SMOKE [" + scenario + "] ===== 耗时: 选型 " + selectMs + "ms + 生成 "
                + genMs + "ms = " + (selectMs + genMs) + "ms；进度节点 "
                + progressLogs.size() + " 个（含「修复 N 轮」后缀的即重试分布）=====");

        // 断言（结构级，不硬编码组件组合——选型是模型行为，校验已由 generateInstances 兜底）
        Assert.assertTrue("场景 " + scenario + " 应至少生成 1 个变量", !batch.variables().isEmpty());
        Assert.assertTrue("场景 " + scenario + " 应至少生成 1 个 widget", !batch.widgets().isEmpty());
        return batch;
    }

    /** 场景 A（最小）：订单列表展示 → 期望 ObjectSetVariable + ObjectTableWidget 量级 */
    @Test
    public void testScenarioAMinimal() {
        GenerationBatch batch = runScenario("A", REQUIREMENT_A);
        Objects.requireNonNull(batch);
        System.out.println("SMOKE 场景 A 通过（内存态校验零错误）");
    }

    /**
     * 场景 B（组合）：订单列表 + 状态筛选 + 每日金额趋势 → 期望筛/趋势相关组件量级
     * （ObjectSetVariable / ObjectSetFilterVariable / TimeSeriesSetVariable +
     * ObjectTableWidget / FilterListWidget / ChartXYWidget，具体以选型为准）。
     */
    @Test
    public void testScenarioBCombined() {
        GenerationBatch batch = runScenario("B", REQUIREMENT_B);
        Objects.requireNonNull(batch);
        System.out.println("SMOKE 场景 B 通过（内存态校验零错误）");
    }
}
