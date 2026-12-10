package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/** 比较符：不包含。 */
public class NotContainsComparator extends AbstractSingleOperandComparator {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "NOT_CONTAINS";
        }

        @Override
        public String shortComment() {
            return "不包含";
        }
    }
}
