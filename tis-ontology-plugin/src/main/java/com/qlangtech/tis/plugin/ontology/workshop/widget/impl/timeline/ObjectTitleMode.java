package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/**
 * 事件标题的「对象标题」实现：零字段，取对象主键（identity 属性）的行值
 * —— 该列由后端 {@code get_data} 响应按层附带（{@code identityProp}），前端不猜列名。
 *
 * <p>不建 {@code .json}：没有任何 {@code @FormField}，没有可描述的表单项（先例
 * {@code chartxy.LegendOff}）。{@code getDisplayName()} 的返回值 {@code "Object Title"}
 * 是 {@code TimelineLayer.json} 里 {@code titleMode.dftVal} 的匹配锚点 ——
 * 前端新建时按 displayName 逐字匹配预选 impl，两边改动必须同步。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public class ObjectTitleMode extends AbstractTitleMode {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "Object Title";
        }

        @Override
        public String shortComment() {
            return "对象标题（取对象主键的行值）";
        }
    }
}
