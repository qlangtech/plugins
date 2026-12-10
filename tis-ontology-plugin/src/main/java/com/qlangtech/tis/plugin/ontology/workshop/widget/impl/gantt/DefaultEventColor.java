package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/**
 * 事件配色的「默认」实现：零字段，前端按图层顺序取内置调色板自动配色
 * （与 chart-xy / timeline 的 PALETTE 循环同一行为）。
 *
 * <p>无 {@code .json}：没有任何 {@code @FormField}，没有可描述的表单项。
 * displayName {@code "Default"} 是 {@code GanttLayer.json} 里 {@code eventColor.dftVal}
 * 的逐字匹配锚点。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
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
