package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;

/**
 * 指标取值类型：字符串实现。取值变量候选只列 STRING 档，没有数值格式化
 * （该字段只在 {@link NumberValueType} 上存在，表单层面不可表示）。
 *
 * <p>多态体系见父类 {@link AbstractMetricValueType}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class StringValueType extends AbstractMetricValueType {

    private static final long serialVersionUID = 1L;

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
            // 覆盖基类兜底：字符串档变量候选（带「配置」hyperlink creator），均惰性构建 ——
            // descriptor 构造期零重逻辑；调用必须急切（方法引用 :: 挂不上重载）
            this.registerSelectOptions(KEY_VALUE_VARIABLE,
                    WidgetOptionHelper.getFieldRefConfig(VariableType.STRING));
        }

        @Override
        public String getDisplayName() {
            return "String";
        }

        @Override
        public String shortComment() {
            return "字符串变量";
        }
    }
}
