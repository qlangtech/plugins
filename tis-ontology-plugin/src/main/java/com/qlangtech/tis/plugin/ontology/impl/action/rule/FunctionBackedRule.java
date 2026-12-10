/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.qlangtech.tis.plugin.ontology.impl.action.rule;

import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;

import java.util.List;

/**
 * 函数支持规则
 *
 * 通过自定义函数执行复杂业务逻辑
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/6
 */
public class FunctionBackedRule extends OntologyActionRule {

    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String functionId;

    /**
     * 函数形参 ← 取值来源的映射行。可为空：函数可以没有入参。
     *
     * @see OntologyActionRule#buildMappedValues(java.util.List, java.util.Map)
     */
    @FormField(ordinal = 1, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN,
            desClazz = PropertyMappingConfig.class, validate = {})
    public List<PropertyMappingConfig> parameterMappings;

    @FormField(ordinal = 2, type = FormFieldType.ENUM, validate = {})
    public Boolean async = false;

    @FormField(ordinal = 3, type = FormFieldType.INT_NUMBER, validate = {})
    public Integer timeoutSeconds = 60;

    @Override
    public RuleType getRuleType() {
        return RuleType.FUNCTION_BACKED;
    }

    @Override
    public String identityValue() {
        return "function_backed";
    }

    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> literia = initLiteria();
        literia.add(new UDFDesc("functionId", this.functionId));
        literia.add(new UDFDesc(PropertyMappingConfig.KEY_MAPPINGS, PropertyMappingConfig.literia(this.parameterMappings)));
        literia.add(new UDFDesc("async", String.valueOf(this.async)));
        literia.add(new UDFDesc("timeoutSeconds", String.valueOf(this.timeoutSeconds)));
        return literia;
    }

    @Override
    public void accept(AdapterRuleVisitor visitor) {
        visitor.visit(this);
    }

    @TISExtension
    public static class DefaultDescriptor extends BaseRuleDescriptor {

        public DefaultDescriptor() {
            super();
            // SELECTABLE 字段必须在 descriptor 上登记候选来源，否则 DescriptorsJSON#getSelectOptions
            // 直接抛异常、整张表单打不开。走 FieldRefConfig 重载（与变量族惯例一致）：急切调用，
            // config 构造期零重逻辑；候选 = 当前本体域全部已注册 Function（value 即
            // identityValue()），渲染期取不到上下文时 helper 内部降级为空列表。
            this.registerSelectOptions("functionId", WidgetOptionHelper.getOntologyFunctionOptions());
        }

        @Override
        public RuleType getRuleType() {
            return RuleType.FUNCTION_BACKED;
        }
    }
}
