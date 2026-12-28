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

import com.google.common.collect.Lists;
import com.qlangtech.tis.manage.common.OptionWithEndType;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.SelectedTab;
import com.qlangtech.tis.plugin.datax.ThreadCacheTableCols;
import com.qlangtech.tis.plugin.datax.transformer.OutputParameter;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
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
 * 带唯一 to 目标列（虚拟列）的 UDF 抽象：取 {@code from} 列值经子类逻辑处理后写入
 * {@code to} 列（与 {@link AbstractFromColumnUDFDefinition} 的 from 对称）。
 * <p>
 * {@code to}、出参描述及 from/to 候选脚本都收敛在本类；是否附加值转化等子类特性
 * （如 {@link CopyValUDF} 的 valTransform）由子类自行扩展，避免兄弟 UDF
 * （{@link SubStrUDF} 族）连带继承用不到的表单项。
 *
 * @see AbstractFromColumnUDFDefinition
 */
public abstract class AbstractToColumnUDFDefinition extends AbstractFromColumnUDFDefinition {

    @FormField(ordinal = 10, type = FormFieldType.MULTI_SELECTABLE, validate = {Validator.require})
    public TargetColType to;


    public static List<TargetColType> getCols() {
        return Lists.newArrayList();
    }

    protected TargetColType getTO() {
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
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> literia = super.getLiteria();
        literia.add(new UDFDesc(KEY_TO, this.getTO().getLiteria()));
        return literia;
    }
}
