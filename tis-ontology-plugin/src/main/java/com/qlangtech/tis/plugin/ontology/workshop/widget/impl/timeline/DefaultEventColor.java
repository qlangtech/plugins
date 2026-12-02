package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/**
 * 事件配色的「默认」实现：零字段，前端按图层顺序取调色板自动配色。
 *
 * <p>不建 {@code .json}：没有任何 {@code @FormField}，没有可描述的表单项（先例
 * {@code chartxy.LegendOff}）。{@code getDisplayName()} 的返回值 {@code "Default"}
 * 是 {@code TimelineLayer.json} 里 {@code eventColor.dftVal} 的匹配锚点 ——
 * 前端新建时按 displayName 逐字匹配预选 impl，两边改动必须同步。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public class DefaultEventColor extends AbstractEventColor {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "Default";
        }

        @Override
        public String shortComment() {
            return "自动配色（按图层顺序取调色板）";
        }
    }
}
