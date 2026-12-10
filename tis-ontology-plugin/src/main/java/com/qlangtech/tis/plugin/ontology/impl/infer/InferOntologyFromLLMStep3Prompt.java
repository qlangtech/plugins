package com.qlangtech.tis.plugin.ontology.impl.infer;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.util.IPluginContext;

import java.util.Optional;

import static com.qlangtech.tis.plugin.ontology.impl.infer.InferOntologyFromLLMStep1.getOntologyPluginMeta;

/**
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/6/8
 */
public class InferOntologyFromLLMStep3Prompt extends OneStepOfMultiSteps {

    @FormField(type = FormFieldType.TEXTAREA, ordinal = 2, validate = {Validator.require})
    public String linkTypePrompt;

    /**
     * 是否启用 Linker 候选数据校验（issue tis#519）：对 LLM 推断出的 FK 关系
     * 执行 distinct 值包含率比对 + 试 join，判定结果（已验证/存疑/已跳过）在
     * Step5 review 列表中展示。布尔开关按工程唯一写法声明：
     * {@code Boolean}/{@code boolean} 字段 + {@code FormFieldType.ENUM}，
     * 前端按 bool_mode 自动渲染为「是/否」开关。
     */
    @FormField(ordinal = 3, type = FormFieldType.ENUM, validate = {Validator.require})
    public boolean enableDataValidation = true;

    /**
     * 自动剔除存疑项：开启时保存阶段自动跳过判定为「存疑(weak)」的候选 Linker
     * （等价于人工反选）；缺省关闭，反选权留给人工。
     */
    @FormField(ordinal = 4, type = FormFieldType.ENUM, validate = {Validator.require})
    public boolean autoDeselectWeak = false;

    /**
     * 巧合命中时启用 LLM 语义仲裁：key 列稠密且两侧列名无关联词时（值域证据
     * 可能是巧合），由只看名字与描述的二次 LLM 判断确认；关闭时直接判「存疑」。
     */
    @FormField(ordinal = 5, type = FormFieldType.ENUM, validate = {Validator.require})
    public boolean llmCoincidenceJudge = false;


    @Override
    protected void processPreSaved(IPluginContext pluginContext, Context currentCtx, OneStepOfMultiSteps[] preSavedStepPlugins) {

        InferOntologyFromLLMStep1 step1 = (InferOntologyFromLLMStep1) preSavedStepPlugins[Step.Step1.getStepIndex()];
        OntologyPluginMeta ometa = getOntologyPluginMeta(pluginContext, Optional.of(currentCtx));

        DeserializeOntologyRes.getOntologyResInfer(ometa.getDomain(), pluginContext, currentCtx, this, step1);
    }

    @TISExtension
    public static final class DftDesc extends OneStepOfMultiSteps.BasicDesc {
        @Override
        public OneStepOfMultiSteps.Step getStep() {
            return Step.Step4;
        }

        @Override
        public Optional<OneStepOfMultiSteps.BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            return Optional.of(new InferOntologyFromLLMStep3Execute.DftDesc());
        }

        @Override
        public String getStepDescription() {
            return Ontology.OntologyEnum.Linker.name() + "提示词";
        }
    }
}
