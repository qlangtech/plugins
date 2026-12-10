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

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.annotation.JSONField;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.MultiStepsSupportHost;
import com.qlangtech.tis.extension.MultiStepsSupportHostDescriptor;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.ds.ColumnMetaData;
import com.qlangtech.tis.plugin.ds.DataSourceFactory;
import com.qlangtech.tis.plugin.ds.manipulate.ManipulateItemsProcessor;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.objtype.DefaultOntologyObjectType;
import com.qlangtech.tis.sql.parser.tuple.creator.EntityName;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * 在本体管理域内把目标数据库中的表批量导出为 OntologyObjectType 实例。
 *
 * <p>与 {@link ExportToOntologyInDataSource}（反方向：在数据源实例内选目标本体域导出）
 * 的入口互补——本插件从本体域页面的「技能」菜单发起，两步向导：Step1 选数据库，
 * Step2 多选该库的表（已导入到本域的表候选灰显）。
 *
 * <p>一次性动作（非持久化）：保存即执行导入，不在域技能列表留下配置记录。
 * 因此 {@link #afterManipuldateProcess} 不调 super——不能把本次的临时表单实例
 * 注入 ManipulatePluginCacheRegister 内存注册表（同 InferOntologyFromLLMHost 做法）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 * @see ExportToOntologyInDataSource
 * @see com.qlangtech.tis.plugin.manipulate.BasicManipuldateProcessor
 */
@SuppressWarnings("all")
public class ImportToOntologyFromDataSource extends OntologyDomainManipulate implements IdentityName,
        MultiStepsSupportHost, IPluginStore.ManipuldateProcessor {

    private OneStepOfMultiSteps[] _stepsPlugin;

    @Override
    public void setSteps(OneStepOfMultiSteps[] stepsPlugin) {
        this._stepsPlugin = Objects.requireNonNull(stepsPlugin, "stepsPlugin can not be null");
        final int FIXED_STEPS_LENGTH = 2;
        if (stepsPlugin.length != FIXED_STEPS_LENGTH) {
            throw new IllegalStateException("stepsPlugin.length must be equal to " + FIXED_STEPS_LENGTH);
        }
    }

    @JSONField(serialize = false)
    @Override
    public OneStepOfMultiSteps[] getMultiStepsSavedItems() {
        return this._stepsPlugin;
    }

    /**
     * {@link OntologyDomainManipulate#initialize()} 在
     * {@link com.qlangtech.tis.plugin.manipulate.BasicManipuldateProcessor} 的 final
     * 模板中从未被调用，保留空实现仅为满足抽象约束（同 InferOntologyFromLLMHost）。
     */
    @Override
    public void initialize() {
    }

    @Override
    public String identityValue() {
        return "import_to_ontology_from_ds";
    }

    @Override
    protected void afterManipuldateProcess(IPluginContext pluginContext, Optional<Context> context,
                                           ManipulateItemsProcessor itemsProcessor) {
        // 不调 super.afterManipuldateProcess：一次性动作，实例不能进入域技能内存注册表
        Context ctx = context.orElseThrow();
        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(itemsProcessor.getPluginMeta());
        final String domain = meta.getDomain();
        if (StringUtils.isEmpty(domain)) {
            throw new IllegalStateException("param domain can not be empty");
        }

        ImportToOntologyStep1SelectDb step1 =
                (ImportToOntologyStep1SelectDb) _stepsPlugin[OneStepOfMultiSteps.Step.Step1.getStepIndex()];
        ImportToOntologyStep2SelectTables step2 =
                (ImportToOntologyStep2SelectTables) _stepsPlugin[OneStepOfMultiSteps.Step.Step2.getStepIndex()];
        if (StringUtils.isEmpty(step1.db)) {
            throw new IllegalArgumentException("property db can not be empty");
        }
        if (CollectionUtils.isEmpty(step2.targetTables)) {
            throw new IllegalStateException("targetTables can not be null");
        }

        DataSourceFactory ds = Objects.requireNonNull(DataSourceFactory.load(step1.db),
                "ds:" + step1.db + " relevant instance can not be null");

        List<String> imported = Lists.newArrayList();
        List<String> skipped = Lists.newArrayList();
        ds.visitFirstConnection((conn) -> {
            for (IdentityName tab : step2.targetTables) {
                EntityName entityName = EntityName.parse(tab.identityValue());
                String tabName = entityName.getTableName();
                // 跳过已存在：目标域中已有同名 object type 不覆盖
                if (CollectionUtils.isNotEmpty(OntologyObjectType.getPluginStore(domain, tabName).getPlugins())) {
                    skipped.add(tabName);
                    continue;
                }
                List<ColumnMetaData> tableMetadata = ds.getTableMetadata(conn, false, entityName);
                DefaultOntologyObjectType objectType =
                        ExportToOntologyInDataSource.buildObjectType(step1.db, entityName, tableMetadata);
                IPluginStore<OntologyObjectType> objTypeStore =
                        OntologyObjectType.getPluginStore(domain, tabName);
                objTypeStore.setPlugins(pluginContext, context,
                        List.of(new Descriptor.ParseDescribable<>(objectType)));
                imported.add(tabName);
            }
        });

        StringBuilder summary = new StringBuilder("已经成功导入").append(imported.size())
                .append("条 Ontology（本体）实例到'").append(domain).append("'");
        if (!skipped.isEmpty()) {
            summary.append("，跳过已存在：").append(String.join(",", skipped));
        }
        pluginContext.addActionMessage(ctx, summary.toString());
    }

    @TISExtension
    public static final class DftDesc extends BasicDesc
            implements MultiStepsSupportHostDescriptor<ImportToOntologyFromDataSource>, IEndTypeGetter,
            DescriptorUseableShortComment {

        @Override
        public Class<ImportToOntologyFromDataSource> getHostClass() {
            return ImportToOntologyFromDataSource.class;
        }

        @Override
        public List<OneStepOfMultiSteps.BasicDesc> getStepDescriptionList() {
            return List.of(new ImportToOntologyStep1SelectDb.Desc(), new ImportToOntologyStep2SelectTables.Desc());
        }

        /**
         * 无需要预置进客户端多步上下文的额外参数（表候选在 Step2 的 json 静态 ref 中自行反射）
         */
        @Override
        public void appendExternalProps(com.alibaba.fastjson.JSONObject multiStepsCfg) {

        }

        @Override
        public String getDisplayName() {
            return "Import From DataSource";
        }

        @Override
        public EndType getEndType() {
            return EndType.Ontology;
        }

        @Override
        public String shortComment() {
            return "选择数据源中的表批量导入为本体对象";
        }
    }
}
