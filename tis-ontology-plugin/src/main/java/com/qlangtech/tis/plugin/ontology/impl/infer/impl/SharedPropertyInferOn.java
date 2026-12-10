package com.qlangtech.tis.plugin.ontology.impl.infer.impl;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.TextAreaContentMode;
import com.qlangtech.tis.plugin.annotation.Validator;

/**
 * 启用 SharedProperty 推理的实现：携带用于 LLM 推理生成共享属性的提示词，
 * 默认提示词经本类同名 .json 资源的 {@code dftVal} Groovy 表达式取自
 * {@code OntologyResourceInferenceConfig.sharedPropertyConfig.getPrompt()}。
 *
 * <p>与 {@link ValueTypeInferOn} 不能共用一个 On 类：两组开关各自的默认提示词不同，
 * 默认值锚在子类 json 上（descriptor id = 子类 FQCN，必须分开）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class SharedPropertyInferOn extends OntologyResInfer {

    @FormField(type = FormFieldType.TEXTAREA, ordinal = 0, validate = {Validator.require})
    public String prompt;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
        public DefaultDescriptor() {
            super();
            TextAreaContentMode.markdown
                    .setStyle(this.fieldExtraDescs.getProp("prompt").getProps(), 5);
        }

        @Override
        public String getDisplayName() {
            return SWITCH_ON;
        }

        @Override
        public String shortComment() {
            return "启用SharedProperty推理，抽取多表共享属性";
        }
    }

    @Override
    public boolean enable() {
        return true;
    }

    @Override
    public String getPrompt() {
        return this.prompt;
    }
}
