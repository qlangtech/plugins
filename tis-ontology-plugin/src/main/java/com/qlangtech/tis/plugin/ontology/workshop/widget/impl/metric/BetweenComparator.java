package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/** 比较符：介于区间（含边界）。 */
public class BetweenComparator extends AbstractRangeComparator {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends RangeDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "BETWEEN";
        }

        @Override
        public String shortComment() {
            return "介于区间";
        }
    }
}
