package com.qlangtech.tis.plugin.ontology.impl.infer.impl;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.TextAreaContentMode;
import com.qlangtech.tis.plugin.annotation.Validator;

/**
 * 启用 ValueType 推理的实现：携带用于 LLM 推理生成值类型（+约束）的提示词，
 * 默认提示词经本类同名 .json 资源的 {@code dftVal} Groovy 表达式取自
 * {@code OntologyResourceInferenceConfig.valueType.getPrompt()}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class ValueTypeInferOn extends OntologyResInfer {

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
            return "启用ValueType推理，生成值类型+约束";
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
