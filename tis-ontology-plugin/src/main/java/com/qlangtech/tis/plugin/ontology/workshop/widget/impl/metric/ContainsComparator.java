package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/** 比较符：包含。 */
public class ContainsComparator extends AbstractSingleOperandComparator {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "CONTAINS";
        }

        @Override
        public String shortComment() {
            return "包含";
        }
    }
}
