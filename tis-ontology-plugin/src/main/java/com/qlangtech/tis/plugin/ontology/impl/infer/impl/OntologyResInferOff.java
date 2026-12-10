package com.qlangtech.tis.plugin.ontology.impl.infer.impl;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/**
 * 本体资源推理的「关闭」实现：零字段，该资源不参与 LLM 推理。
 *
 * <p>ValueType 与 SharedProperty 两组开关共用本类（两者的关闭态没有任何差异，
 * 差异只在各 On 实现的提示词上）。
 *
 * <p>不建 {@code .json}：没有任何 {@code @FormField}，没有可描述的表单项。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class OntologyResInferOff extends OntologyResInfer {

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return SWITCH_OFF;
        }

        @Override
        public String shortComment() {
            return "关闭该本体资源的推理";
        }
    }

    @Override
    public boolean enable() {
        return false;
    }

    @Override
    public String getPrompt() {
        return null;
    }
}
