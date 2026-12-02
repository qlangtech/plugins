package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;

/**
 * 事件标题的「自定义文本」实现：本图层全部事件显示 {@link #customTitle} 这段固定文案。
 *
 * <p>字段从宿主 {@link TimelineLayer} 下沉到本子类（多态化的动因见
 * {@link AbstractTitleMode} 的 javadoc）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public class CustomTitleMode extends AbstractTitleMode {

    private static final long serialVersionUID = 1L;

    public static final String KEY_CUSTOM_TITLE = "customTitle";

    /**
     * 自定义标题文本 —— 本图层全部事件统一显示这段文案。
     */
    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT)
    public String customTitle;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        @Override
        public String getDisplayName() {
            return "Custom Title";
        }

        @Override
        public String shortComment() {
            return "自定义文本（本图层统一文案）";
        }
    }
}
