package com.qlangtech.tis.plugin.ontology.workshop;

import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.MultiStepsSupportHostDescriptor;
import com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopAIGeneratePreviewStep;
import com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopAIGeneratePromptStep;
import com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopModuleConfigStep;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * step-22 钉子测试：WorkshopModule 创建向导的步骤链拓扑。
 *
 * <p>三处同源（清单 ⟂ 链 ⟂ 断言，TestActionStepChain 同款思路）：
 * <ul>
 *   <li>各步骤 Descriptor 的 {@code getStep()} 序号互不重叠且按 1→2→3 递进；</li>
 *   <li>{@code nextPluginDesc} 链 Step1→Step2→Step3→empty（末步即 {@code isFinalStep}）；</li>
 *   <li>宿主 {@code getStepDescriptionList()} 顺序与链一致（前端 nz-steps 渲染序）。</li>
 * </ul>
 *
 * <p>另含宿主字段映射断言：{@code setSteps} 把 Step1 配置回拷宿主字段（存量直读方
 * {@code module.name} 语义保持）；{@code identityValue()} 在步骤组装后取 Step1.name。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class TestWorkshopModuleStepChain {

    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            return tis != null //
                    && !Objects.requireNonNull(tis.getDescriptorList(IWorkshopWidget.class)).isEmpty();
        } catch (Throwable t) {
            return false;
        }
    }

    private static void assumeEnv() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());
    }

    private static WorkshopModuleConfigStep.Desc step1Desc() {
        return new WorkshopModuleConfigStep.Desc();
    }

    private static WorkshopAIGeneratePromptStep.Desc step2Desc() {
        return new WorkshopAIGeneratePromptStep.Desc();
    }

    private static WorkshopAIGeneratePreviewStep.Desc step3Desc() {
        return new WorkshopAIGeneratePreviewStep.Desc();
    }

    // ──────────────────── 1. 步骤链拓扑 ────────────────────

    @Test
    public void testStepIndexesAreDisjointAndSequential() {
        assumeEnv();
        Assert.assertEquals(OneStepOfMultiSteps.Step.Step1, step1Desc().getStep());
        Assert.assertEquals(OneStepOfMultiSteps.Step.Step2, step2Desc().getStep());
        Assert.assertEquals(OneStepOfMultiSteps.Step.Step3, step3Desc().getStep());
    }

    @Test
    public void testNextPluginDescChainAndFinalStep() {
        assumeEnv();
        Optional<OneStepOfMultiSteps.BasicDesc> nextOf1 = step1Desc().nextPluginDesc(null);
        Assert.assertTrue("Step1 必须有下一步", nextOf1.isPresent());
        Assert.assertEquals("Step1 的下一步应为 Step2", OneStepOfMultiSteps.Step.Step2,
                nextOf1.get().getStep());
        Assert.assertFalse(step1Desc().isFinalStep());

        Optional<OneStepOfMultiSteps.BasicDesc> nextOf2 = step2Desc().nextPluginDesc(null);
        Assert.assertTrue("Step2 必须有下一步", nextOf2.isPresent());
        Assert.assertEquals("Step2 的下一步应为 Step3", OneStepOfMultiSteps.Step.Step3,
                nextOf2.get().getStep());
        Assert.assertFalse(step2Desc().isFinalStep());

        Optional<OneStepOfMultiSteps.BasicDesc> nextOf3 = step3Desc().nextPluginDesc(null);
        Assert.assertFalse("Step3 是末步", nextOf3.isPresent());
        Assert.assertTrue("末步 isFinalStep 应为 true", step3Desc().isFinalStep());
    }

    @Test
    public void testHostStepDescriptionListMatchesChain() {
        assumeEnv();
        WorkshopModuleWithInfer.DefaultDescriptor hostDesc = new WorkshopModuleWithInfer.DefaultDescriptor();
        List<OneStepOfMultiSteps.BasicDesc> steps = hostDesc.getStepDescriptionList();
        Assert.assertEquals("三步向导", 3, steps.size());
        Assert.assertEquals(OneStepOfMultiSteps.Step.Step1, steps.get(0).getStep());
        Assert.assertEquals(OneStepOfMultiSteps.Step.Step2, steps.get(1).getStep());
        Assert.assertEquals(OneStepOfMultiSteps.Step.Step3, steps.get(2).getStep());
        Assert.assertEquals(WorkshopModuleWithInfer.class, hostDesc.getHostClass());

        // 步骤描述（前端 nz-steps 文案）非空
        for (OneStepOfMultiSteps.BasicDesc desc : steps) {
            Assert.assertTrue("步骤描述不能为空", !desc.getStepDescription().isEmpty());
        }
    }

    /**
     * 宿主 Descriptor 必须实现 {@link MultiStepsSupportHostDescriptor} —— 否则
     * {@code DescriptorsJSON.multiStepsPropsSet} 不会下发 multiStepsCfg，前端不会
     * 进入向导形态（静默退化为旧单表单，无编译信号）。
     */
    /**
     * 搁置后 WithInfer Desc 已摘掉 @TISExtension（注册表里查不到）—— 直接实例化断言；
     * 并反向钉住：普通 WorkshopModule 的 Desc 不得实现 MultiStepsSupportHostDescriptor
     * （否则普通创建表单会被前端渲染成多步骤向导形态）。
     */
    @Test
    public void testHostDescriptorIsMultiStepsCapable() {
        Assert.assertTrue("WorkshopModuleWithInfer descriptor 应实现 MultiStepsSupportHostDescriptor",
                new WorkshopModuleWithInfer.DefaultDescriptor() instanceof MultiStepsSupportHostDescriptor);
        assumeEnv();
        Descriptor<WorkshopModule> plainDesc = TIS.get().getDescriptor(WorkshopModule.class);
        Assert.assertNotNull(plainDesc);
        Assert.assertFalse("普通 WorkshopModule descriptor 不得实现 MultiStepsSupportHostDescriptor（搁置语义）",
                plainDesc instanceof MultiStepsSupportHostDescriptor);
    }

    // ──────────────────── 2. 宿主字段映射 ────────────────────

    @Test
    public void testSetStepsCopiesStep1OntoHostFields() {
        WorkshopModuleConfigStep step1 = new WorkshopModuleConfigStep();
        step1.name = "wizard_module";
        step1.description = "向导创建的模块";
        step1.stateSavingEnabled = true;

        WorkshopModuleWithInfer module = new WorkshopModuleWithInfer();
        module.setSteps(new OneStepOfMultiSteps[]{step1});

        Assert.assertEquals("setSteps 应把 Step1.name 回拷宿主字段（module.name 直读方语义保持）",
                "wizard_module", module.name);
        Assert.assertEquals("向导创建的模块", module.description);
        Assert.assertEquals(Boolean.TRUE, module.stateSavingEnabled);
        Assert.assertEquals("identityValue 应取 Step1.name", "wizard_module", module.identityValue());
    }

    // ──────────────────── 3. 存量兼容（合成兜底） ────────────────────

    /**
     * 存量 XML 实例（无步骤数据）编辑时 {@code getMultiStepsSavedItems} 不能返回空 ——
     * {@code MultiStepsHostPluginFormProperties.getInstancePropsJson} 对空数组直接抛
     * {@code IllegalStateException}，编辑框会炸。
     */
    @Test
    public void testLegacyInstanceSynthesizesStep1InsteadOfEmpty() {
        WorkshopModuleWithInfer legacy = new WorkshopModuleWithInfer();
        legacy.name = "legacy_module";
        legacy.description = "存量模块";
        legacy.stateSavingEnabled = false;

        OneStepOfMultiSteps[] steps = legacy.getMultiStepsSavedItems();
        Assert.assertNotNull(steps);
        Assert.assertEquals("存量实例应合成 Step1 视图（非空数组）", 1, steps.length);
        Assert.assertTrue(steps[0] instanceof WorkshopModuleConfigStep);
        Assert.assertEquals("legacy_module", ((WorkshopModuleConfigStep) steps[0]).name);
        Assert.assertEquals("存量模块", ((WorkshopModuleConfigStep) steps[0]).description);
        Assert.assertEquals("legacy_module", legacy.identityValue());
    }

    /**
     * 多态字段的合成视图要引用宿主同实例（不 deep copy）—— 编辑回填渲染时
     * descriptor 装配依赖实例类型。
     */
    @Test
    public void testLegacySynthesisKeepsPolymorphicFieldTypes() {
        WorkshopModuleWithInfer legacy = new WorkshopModuleWithInfer();
        legacy.autoRefreshConfig = new com.qlangtech.tis.plugin.ontology.workshop.model.AutoRefreshConfigOff();
        legacy.routingConfig = new com.qlangtech.tis.plugin.ontology.workshop.model.RoutingConfigOff();

        WorkshopModuleConfigStep synthesized //
                = (WorkshopModuleConfigStep) legacy.getMultiStepsSavedItems()[0];
        Assert.assertSame("autoRefreshConfig 应引用宿主同实例", legacy.autoRefreshConfig,
                synthesized.autoRefreshConfig);
        Assert.assertSame(legacy.routingConfig, synthesized.routingConfig);
    }

    /**
     * 压轴（存量模块打开编辑框的现场）：{@code MultiStepsHostPluginFormProperties
     * .getInstancePropsJson} 对空步骤直接抛 IllegalStateException —— 存量实例必须
     * 经合成兜底走通整条回填渲染链（含各步骤 descriptor 装配 + 步骤 Item JSON）。
     */
    @Test
    public void testLegacyInstanceEditRenderDoesNotThrow() throws Exception {
        assumeEnv();
        WorkshopModuleWithInfer legacy = new WorkshopModuleWithInfer();
        legacy.name = "legacy_edit_module";
        legacy.description = "存量模块编辑回填";
        legacy.stateSavingEnabled = false;

        com.qlangtech.tis.util.PartialSettedPluginContext pluginContext //
                = new com.qlangtech.tis.util.PartialSettedPluginContext();
        com.alibaba.citrus.turbine.impl.DefaultContext turbieContext //
                = new com.alibaba.citrus.turbine.impl.DefaultContext();
        com.qlangtech.tis.util.UploadPluginMeta.putPluginMeta(turbieContext,
                com.qlangtech.tis.util.UploadPluginMeta.parse(
                        com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN + "_legacy_domain"));
        pluginContext.setContext(turbieContext);
        pluginContext.setLoginUser(() -> com.qlangtech.tis.manage.common.Config.ADMIN_NAME);
        com.qlangtech.tis.util.IPluginContext.setPluginContext(pluginContext);
        try {
            com.qlangtech.tis.extension.impl.MultiStepsHostPluginFormProperties props //
                    = new com.qlangtech.tis.extension.impl.MultiStepsHostPluginFormProperties(
                    new WorkshopModuleWithInfer.DefaultDescriptor());
            com.alibaba.fastjson.JSON json = props.getInstancePropsJson(legacy,
                    java.util.Collections.emptyList());

            Assert.assertNotNull("编辑回填渲染应产出 vals JSON", json);
            com.alibaba.fastjson.JSONObject vals = (com.alibaba.fastjson.JSONObject) json;
            Assert.assertTrue("应含 allStepDesc（三步骤 descriptor 定义）",
                    vals.containsKey("allStepDesc"));
            Assert.assertTrue("应含 multiStepsSavedItems（步骤回填数据）",
                    vals.containsKey("multiStepsSavedItems"));
        } finally {
            com.qlangtech.tis.util.IPluginContext.setPluginContext(null);
        }
    }
}
