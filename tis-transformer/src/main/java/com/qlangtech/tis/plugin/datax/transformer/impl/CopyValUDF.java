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

package com.qlangtech.tis.plugin.datax.transformer.impl;

import com.alibaba.datax.common.element.ColumnAwareRecord;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.manage.common.OptionWithEndType;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.SelectedTab;
import com.qlangtech.tis.plugin.datax.ThreadCacheTableCols;
import com.qlangtech.tis.plugin.datax.transformer.OutputParameter;
import com.qlangtech.tis.plugin.datax.transformer.UDFDefinition;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.datax.transformer.impl.valtransform.AbstractValTransform;
import com.qlangtech.tis.plugin.datax.transformer.impl.valtransform.NoneValTransform;
import com.qlangtech.tis.plugin.datax.transformer.jdbcprop.TargetColType;
import com.qlangtech.tis.plugin.ds.CMeta;
import com.qlangtech.tis.plugin.ds.ContextParamConfig;
import org.apache.commons.collections.MapUtils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * 用于使用虚拟列
 */
public class CopyValUDF extends AbstractFromColumnUDFDefinition {

    private static final String KEY_VAL_TRANSFORM = "valTransform";

    /**
     * 拷贝过程中的值转化插件：默认 none（无转化，原值拷贝）；
     * 选择具体实现（如 DateTime Format）则先转化再写入 to 列。
     * <p>
     * 字段恒非空三件套（缺一即静默失效）：Java 初值 + json dftVal "none" + require；
     * XStream 反序列化旧数据缺该元素时字段为 null（unsafe provider 不执行字段初始化器），
     * 由 {@link #readResolve()} 兜底为 none。
     */
    @FormField(ordinal = 20, validate = {Validator.require})
    public AbstractValTransform valTransform = new NoneValTransform();

    private Object readResolve() {
        if (this.valTransform == null) {
            this.valTransform = new NoneValTransform();
        }
        return this;
    }

    @FormField(ordinal = 10, type = FormFieldType.MULTI_SELECTABLE, validate = {Validator.require})
    public TargetColType to;


    public static List<TargetColType> getCols() {
        return Lists.newArrayList();
    }

    private TargetColType getTO() {
        return Objects.requireNonNull(this.to, "property to can not be null");
    }

    @Override
    public List<OutputParameter> outParameters() {
        return Collections.singletonList(TargetColType.create(this.getTO()));
    }

    public static List<OptionWithEndType> fromColsCandidate() {
        List<CMeta> colsCandidate = SelectedTab.getSelectedCols();
        ThreadCacheTableCols threadCacheTabCols = SelectedTab.getContextTableColsStream();
//        IDataxReader reader //
//                = Objects.requireNonNull(threadCacheTabCols.plugin, "threadCacheTabCols.plugin can not be null");
        Map<String, ContextParamConfig> dbContextParams = threadCacheTabCols.getDBContextParams();
        if (MapUtils.isNotEmpty(dbContextParams)) {
            colsCandidate = Lists.newArrayList(colsCandidate);
            for (Map.Entry<String, ContextParamConfig> entry : dbContextParams.entrySet()) {
                colsCandidate.add(CMeta.create(Optional.empty(), entry.getKey(), entry.getValue().getDataType()));
            }
        }
        return OptionWithEndType.convert(colsCandidate);//.stream().;
    }

    @Override
    public void evaluate(ColumnAwareRecord record) {

        Object fromVal = record.getColumn(this.from);
        if (this.valTransform == null || this.valTransform.isNoop() || fromVal == null) {
            // 无值转化（none / 未设置，或 from 值为空）→ 无改动原值拷贝
            record.setColumn(this.getTO().getName(), fromVal);
            return;
        }
        final String transformed = this.valTransform.transformToString(fromVal);
        if (transformed == null) {
            // 空值列（如 NULL Column）→ 与原值拷贝同路径透传，避免 setString 写 null
            record.setColumn(this.getTO().getName(), fromVal);
            return;
        }
        record.setString(this.getTO().getName(), transformed);
    }

    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> literia = super.getLiteria();
        literia.add(new UDFDesc(KEY_TO, this.getTO().getLiteria()));
        if (this.valTransform != null && !this.valTransform.isNoop()) {
            literia.add(new UDFDesc(KEY_VAL_TRANSFORM, this.valTransform.getLiteria()));
        }
        return literia;
    }

    @TISExtension
    public static class DefaultDescriptor extends UDFDefinition.BasicUDFDesc {
        public DefaultDescriptor() {
            super();
        }

        @Override
        public EndType getTransformerEndType() {
            return EndType.Copy;
        }


        @Override
        public String getDisplayName() {
            return "Copy Field";
        }
    }
}
