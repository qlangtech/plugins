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
package com.qlangtech.tis.plugin.ontology;

import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ds.DataSourceFactory;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.infer.InferOntologyFromLLMStep1;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 「从数据源导入本体对象」第二步：列出第一步所选数据库中的表作为多选候选，
 * 其中已经导入到当前本体域的表灰显（disabled=true）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 * @see ImportToOntologyFromDataSource
 * @see ImportToOntologyStep1SelectDb
 */
public class ImportToOntologyStep2SelectTables extends OneStepOfMultiSteps {

    public static final String KEY_TARGET_TABLES = "targetTables";

    /**
     * 需要导入为本体对象的表
     */
    @FormField(ordinal = 0, type = FormFieldType.MULTI_SELECTABLE, validate = {Validator.require})
    public List<IdentityName> targetTables = Lists.newArrayList();

    /**
     * 纯函数（可测）：把库表清单组装成候选选项。已存在于目标域的表 → 灰显选项，
     * 其余 → 普通选项；顺序与输入一致。
     *
     * @param tabs         数据源中的全部表名
     * @param importedTabs 目标域中已存在同名的表（将被跳过，候选灰显）
     */
    static List<Option> buildTableOptions(List<String> tabs, Set<String> importedTabs) {
        Objects.requireNonNull(tabs, "param tabs can not be null");
        Objects.requireNonNull(importedTabs, "param importedTabs can not be null");
        return tabs.stream()
                .map((tab) -> importedTabs.contains(tab) ? new DisabledTableOption(tab) : new Option(tab, tab))
                .toList();
    }

    /**
     * json "enum" 静态 ref 调用点（uncache_true）：读第一步所选的数据库 + 当前本体域名，
     * 反射出该库的表清单。任何上下文缺失（无 Step1 实例 / 无域 / 无库 / 数据源不可达）
     * 都安静返回空列表，不让静态 ref 炸链路。
     */
    public static List<Option> availableTables() {
        try {
            ImportToOntologyStep1SelectDb step1 =
                    OneStepOfMultiSteps.getPreviousStepInstance(ImportToOntologyStep1SelectDb.class, false);
            if (step1 == null || StringUtils.isEmpty(step1.db)) {
                return Collections.emptyList();
            }
            IPluginContext threadLocalContext = IPluginContext.getThreadLocalInstance();
            OntologyPluginMeta pluginMeta = InferOntologyFromLLMStep1.getOntologyPluginMeta(threadLocalContext, Optional.of(threadLocalContext.getContext()));

            //  OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(itemsProcessor.getPluginMeta());
            // = OntologyPluginMeta.createPluginMeta();
            String domain = pluginMeta.getDomain();
            if (StringUtils.isEmpty(domain)) {
                return Collections.emptyList();
            }
            DataSourceFactory dataSource = DataSourceFactory.load(step1.db);
            List<String> tabs = dataSource.getTablesInDB().getTabs();
            if (CollectionUtils.isEmpty(tabs)) {
                return Collections.emptyList();
            }
            Set<String> imported = tabs.stream()
                    .filter((tab) -> CollectionUtils.isNotEmpty(
                            OntologyObjectType.getPluginStore(domain, tab).getPlugins()))
                    .collect(Collectors.toSet());
            return buildTableOptions(tabs, imported);
        } catch (Throwable e) {
            return Collections.emptyList();
        }
    }

    /**
     * 已导入灰显选项：{@link Option#appendExtraProps(JSONObject)} 是候选序列化
     * （{@code Option.toJson}）唯一的扩展点，前端 MULTI_SELECTABLE 默认渲染是
     * nz-checkbox-group，原生读取 {@code option.disabled} 控制灰显；
     * 同时补写 {@code value}（= val）供 nz-checkbox-group 的 track / nzValue 使用。
     */
    static final class DisabledTableOption extends Option {

        DisabledTableOption(String tab) {
            super(tab, tab);
        }

        @Override
        public void appendExtraProps(JSONObject o) {
            o.put("value", identityValue());
            o.put("disabled", true);
        }
    }

    @TISExtension
    public static class Desc extends OneStepOfMultiSteps.BasicDesc {

        @Override
        public String getStepDescription() {
            return "选择导入表";
        }

        @Override
        public Step getStep() {
            return Step.Step2;
        }

        @Override
        public Optional<BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            return Optional.empty();
        }

        @Override
        public boolean isFinalStep() {
            return true;
        }
    }
}
