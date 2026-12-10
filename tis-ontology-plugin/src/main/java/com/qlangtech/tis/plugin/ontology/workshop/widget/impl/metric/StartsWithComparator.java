package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/** 比较符：开头是。 */
public class StartsWithComparator extends AbstractSingleOperandComparator {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "STARTS_WITH";
        }

        @Override
        public String shortComment() {
            return "开头是";
        }
    }
}
