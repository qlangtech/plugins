package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;

/** 比较符：不介于区间。 */
public class NotBetweenComparator extends AbstractRangeComparator {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends RangeDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "NOT_BETWEEN";
        }

        @Override
        public String shortComment() {
            return "不介于区间";
        }
    }
}
