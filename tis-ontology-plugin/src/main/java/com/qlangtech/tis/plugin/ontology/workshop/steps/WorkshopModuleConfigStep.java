package com.qlangtech.tis.plugin.ontology.workshop.steps;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.workshop.model.ModuleAutoRefreshConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.ModuleRoutingConfig;
import com.qlangtech.tis.util.IPluginContext;

import java.util.Optional;

/**
 * Workshop AI 生成向导（step-22）Step1：模块配置。
 *
 * <p>WorkshopModule 本体已改造为 {@code MultiStepsSupportHost}，本步骤承载原模块
 * 表单的全部配置字段（{@code visitMultiStepsHost} 不解析宿主自身 @FormField，
 * 宿主字段在 {@code setSteps} 时从本步骤实例回拷 —— {@code FunctionMetadata}
 * 同款宿主↔步骤字段映射）。
 *
 * <p>字段与 {@code WorkshopModule} 的 @FormField 一一对应（identity=true 的 name
 * 是模块 identity，也是落盘 identityValue 的来源）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
@SuppressWarnings("all")
public class WorkshopModuleConfigStep extends OneStepOfMultiSteps implements IdentityName {

    /**
     * 模块名（identity）。创建态查重：同 domain 已存在同名模块 → 拦截
     * （编辑态 meta 带 update 标记时跳过）。
     */
    @FormField(identity = true, ordinal = 0, validate = {Validator.require, Validator.identity})
    public String name;

    @FormField(ordinal = 1, type = FormFieldType.TEXTAREA)
    public String description;

    @FormField(ordinal = 3, type = FormFieldType.ENUM)
    public Boolean stateSavingEnabled = false;

    @FormField(ordinal = 4)
    public ModuleAutoRefreshConfig autoRefreshConfig;

    @FormField(ordinal = 5)
    public ModuleRoutingConfig routingConfig;

    @Override
    public String identityValue() {
        return this.name;
    }

    @Override
    protected void processPreSaved(IPluginContext pluginContext, Context currentCtx,
                                   OneStepOfMultiSteps[] preSavedStepPlugins) {
        // 有意保持为空：本钩子在「编辑框回填渲染」（getInstancePropsJson →
        // processCurrentStep）也会被调用，任何有副作用的校验/查重都会在打开编辑框时
        // 误触发；同名/同类实例查重由宿主
        // BasicManipuldateProcessor.manipuldateProcess 的类级检查兜底。
        super.processPreSaved(pluginContext, currentCtx, preSavedStepPlugins);
    }

    @TISExtension
    public static class Desc extends OneStepOfMultiSteps.BasicDesc {

        @Override
        public OneStepOfMultiSteps.Step getStep() {
            return OneStepOfMultiSteps.Step.Step1;
        }

        @Override
        public Optional<OneStepOfMultiSteps.BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            return Optional.of(new WorkshopAIGeneratePromptStep.Desc());
        }

        @Override
        public String getStepDescription() {
            return "模块配置";
        }
    }
}
