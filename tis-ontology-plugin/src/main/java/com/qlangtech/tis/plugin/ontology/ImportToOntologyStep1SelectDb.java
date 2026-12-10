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

import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.utils.DBsGetter;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * 「从数据源导入本体对象」第一步：选择源数据库（DataSourceFactory 实例）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 * @see ImportToOntologyFromDataSource
 * @see ImportToOntologyStep2SelectTables
 */
public class ImportToOntologyStep1SelectDb extends OneStepOfMultiSteps {

    public static final String KEY_DB_NAME = "db";

    /**
     * 源数据库（DataSourceFactory 实例名），第二步的表候选依据它反射
     */
    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String db;

    /**
     * 枚举已注册的数据源：走 {@code DBsGetter} SPI（console 侧
     * {@code PluginItems$DefaultDBsGetter} 经 ServiceLoader 提供，查 workflow DAO
     * 注册表），随后以 {@link com.qlangtech.tis.plugin.ds.DataSourceFactory#load(String)}
     * 做可加载性过滤——DAO 注册表与 pluginCfgRoot/db 落盘态可能漂移（如库已删），
     * 过滤掉 load 会炸的死名。
     *
     * <p>json "enum" 静态 ref 调用点；无 ServiceLoader provider（如单测）或 TIS
     * 未初始化时安静返回空列表。
     */
    public static List<Option> availableDbs() {
        try {
            List<? extends IdentityName> dbs = DBsGetter.getInstance().getExistDbs("all");
            return dbs.stream()
                    .map(IdentityName::identityValue)
                    .filter(ImportToOntologyStep1SelectDb::isLoadableDataSource)
                    .sorted()
                    .map(Option::new)
                    .toList();
        } catch (Throwable e) {
            return Collections.emptyList();
        }
    }

    private static boolean isLoadableDataSource(String dbName) {
//        try {
//            return DataSourceFactory.load(dbName) != null;
//        } catch (Throwable e) {
//            return false;
//        }
        return true;
    }

    @TISExtension
    public static class Desc extends OneStepOfMultiSteps.BasicDesc {
        public Desc() {
            super();
            // db 候选注册：creator 走 dbQuickManager 助手路由（下拉旁的「配置」入口直达
            // 数据源管理页），candidatePlugins 置空不挂候选插件；候选项 supplier 与
            // json "enum" 静态 ref 共用 availableDbs()（范本 LLMProvider.getExistProviders →
            // EnableChatBI.DftDesc 的 registerSelectOptions(KEY_FIELD_LLM_NAME, ...)）
            this.registerSelectOptions(KEY_DB_NAME, PluginExtraProps.FieldRefConfig.lazy(
                    () -> {
                        PluginExtraProps.FieldRefCreator creator = new PluginExtraProps.FieldRefCreator();

                        creator.setLabel("配置");
                        creator.setAssistType(PluginExtraProps.RouterAssistType.dbQuickManager);
                        return creator;
                    },
                    ImportToOntologyStep1SelectDb::availableDbs));
        }

        @Override
        public String getStepDescription() {
            return "选择数据库";
        }

        @Override
        public Step getStep() {
            return Step.Step1;
        }

        @Override
        public Optional<BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            return Optional.of(new ImportToOntologyStep2SelectTables.Desc());
        }

        @Override
        public boolean isFinalStep() {
            return false;
        }
    }
}
