package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/**
 * 扇区配色的「默认」实现：零字段，前端按扇区序取内置调色板自动配色
 * （与 chart-xy / timeline 的 PALETTE 循环同一行为）。
 *
 * <p>无 {@code .json}：没有任何 {@code @FormField}，没有可描述的表单项。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class DefaultSegmentColor extends AbstractSegmentColor {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        @Override
        public String getDisplayName() {
            return "Default";
        }

        @Override
        public String shortComment() {
            return "默认配色（调色板顺序取色）";
        }
    }
}
