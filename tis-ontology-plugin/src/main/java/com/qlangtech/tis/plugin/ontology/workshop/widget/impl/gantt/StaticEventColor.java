package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.utils.InputColor;

/**
 * 事件配色的「静态指定」实现：本图层全部事件统一用构建者给定的颜色，
 * 对标 Palantir Gantt Chart 的 <i>Event color → Static</i>。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public class StaticEventColor extends AbstractEventColor {

    private static final long serialVersionUID = 1L;

    /**
     * 十六进制色值（如 {@code #1890ff}）。出入站 processor 已处理
     * {@code #rrggbb} 字符串 ⇄ {@link InputColor} 的互转，本类无感知。
     */
    @FormField(ordinal = 0, type = FormFieldType.Color)
    public InputColor color;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        @Override
        public String getDisplayName() {
            return "Static";
        }

        @Override
        public String shortComment() {
            return "静态指定颜色";
        }
    }
}
