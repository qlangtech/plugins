package com.qlangtech.tis.plugin.ontology.impl.infer;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.TextAreaContentMode;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.infer.impl.OntologyResInfer;
import com.qlangtech.tis.plugin.ontology.impl.infer.impl.OntologyResInferOff;
import com.qlangtech.tis.plugin.ontology.impl.infer.impl.SharedPropertyInferOn;
import com.qlangtech.tis.plugin.ontology.impl.infer.impl.ValueTypeInferOn;
import com.qlangtech.tis.util.IPluginContext;

import java.util.List;
import java.util.Optional;

import static com.qlangtech.tis.plugin.ontology.impl.infer.InferOntologyFromLLMStep1.getOntologyPluginMeta;

/**
 * 确认valueType的提示词
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/6/8
 */
public class InferOntologyFromLLMStep2Prompt extends OneStepOfMultiSteps {

    public static final String KEY_FIELD_VALUE_TYPE_INFER = "valueTypeInfer";
    public static final String KEY_FIELD_SHARED_PROPERTY_INFER = "sharedPropertyInfer";

    @FormField(type = FormFieldType.TEXTAREA, ordinal = 1, validate = {Validator.require})
    public String glossaryPrompt;

    // 原 ordinal 2/3（enableValueTypeInfer + valueTypePrompt）、4/5（enableSharedPropertyInfer
    // + sharedPropertyPrompt）两对「开关 + 提示词」合并为 off/on 两态多态 Describable
    // （OntologyResInfer 体系，见 infer/impl/ 包）；ordinal 3 / 5 留空不重排。
    // 声明类型必须是抽象基类：写具体子类则 off 态在类型层面不可表示。
    @FormField(ordinal = 2, validate = {Validator.require})
    public OntologyResInfer valueTypeInfer = new OntologyResInferOff();

    @FormField(ordinal = 4, validate = {Validator.require})
    public OntologyResInfer sharedPropertyInfer = new OntologyResInferOff();

    @Override
    protected void processPreSaved(IPluginContext pluginContext, Context ctx, OneStepOfMultiSteps[] preSavedStepPlugins) {
        InferOntologyFromLLMStep1 step1 = (InferOntologyFromLLMStep1) preSavedStepPlugins[Step.Step1.getStepIndex()];
        OntologyPluginMeta ometa = getOntologyPluginMeta(pluginContext, Optional.of(ctx));

        DeserializeOntologyRes.getOntologyResInfer(ometa.getDomain(), pluginContext, ctx, this, step1);


    }

    @TISExtension
    public static final class DftDesc extends OneStepOfMultiSteps.BasicDesc {
        public DftDesc() {
            super();
            // 候选裁剪：两个 On 实现在各自字段上互斥，只留 Off + 本字段的 On 实现
            // （subDescEnumFilter 经 PluginExtraProps.load() 最后合并到宿主 json 之上，
            // 消费方 PropertyType.applicableDescriptors；过滤入口 OntologyResInfer.descFilter）
            this.fieldExtraDescs.getProp(KEY_FIELD_VALUE_TYPE_INFER) //
                    .setDescFilter(OntologyResInfer.class //
                            , OntologyResInferOff.DefaultDescriptor.class //
                            , ValueTypeInferOn.DefaultDescriptor.class);

            this.fieldExtraDescs.getProp(KEY_FIELD_SHARED_PROPERTY_INFER) //
                    .setDescFilter(OntologyResInfer.class //
                            , OntologyResInferOff.DefaultDescriptor.class //
                            , SharedPropertyInferOn.DefaultDescriptor.class);

            TextAreaContentMode.markdown
                    .setStyle(this.fieldExtraDescs.getProp("glossaryPrompt").getProps(), 5);


        }

        @Override
        public OneStepOfMultiSteps.Step getStep() {
            return Step.Step2;
        }

        @Override
        public Optional<OneStepOfMultiSteps.BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            return Optional.of(new InferOntologyFromLLMStep2Execute.DftDesc());
        }

        @Override
        public String getStepDescription() {
            return String.join(",", List.of(Ontology.OntologyEnum.ValueType.name())) + "等提示词设置";
        }
    }
}
