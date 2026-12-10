package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/** 比较符：结尾是。 */
public class EndsWithComparator extends AbstractSingleOperandComparator {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "ENDS_WITH";
        }

        @Override
        public String shortComment() {
            return "结尾是";
        }
    }
}
