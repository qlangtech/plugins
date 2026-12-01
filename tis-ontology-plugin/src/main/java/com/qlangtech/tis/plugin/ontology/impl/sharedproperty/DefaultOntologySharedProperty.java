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
package com.qlangtech.tis.plugin.ontology.impl.sharedproperty;

import com.alibaba.citrus.turbine.Context;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologySharedProperty;
import com.qlangtech.tis.plugin.ontology.OntologyUtils;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.sync.OntologyNeo4jSyncService;
import com.qlangtech.tis.plugin.ontology.sync.OntologySyncQueue;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;
import com.qlangtech.tis.util.IPluginContext;

import java.util.List;
import java.util.Optional;

/**
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/5/28
 */
public class DefaultOntologySharedProperty extends OntologySharedProperty implements IPluginStore.AfterPluginSaved {

    @Override
    public void afterSaved(IPluginContext pluginContext, Optional<Context> context) {
        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(pluginContext.getContext());
        final DefaultOntologySharedProperty self = this;
        OntologySyncQueue.enqueue(new OntologySyncQueue.OntologySyncTask(meta) {
            @Override
            protected void sync(OntologyPluginMeta meta) {
                OntologyNeo4jSyncService.getInstance().syncSharedProperty(meta.getDomain(), self);
            }
        });
    }

    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> literia = Lists.newArrayList();
        literia.add(new UDFDesc("Name", this.name));
        literia.add(new UDFDesc("Type", this.getOntologyType().getLiteria()));
        literia.add(new UDFDesc("Description", this.description));
        if (org.apache.commons.lang.StringUtils.isNotBlank(this.alias)) {
            literia.add(new UDFDesc("Alias", this.alias));
        }
        return literia;
    }

    @TISExtension
    public static class DefaultDesc extends Ontology.BasicDesc {
        public static final String KEY_DISPLAY_NAME_SHARED_PROPERTY = "Shared Property";
        public DefaultDesc() {
            super();
        }

//        @Override
//        public EndType getEndType() {
//            return EndType.Shared;
//        }


        public boolean validateName(
                IFieldErrorHandler msgHandler, Context context, String fieldName, String value) {
            return OntologyUtils.validateIdentityDuplicate(msgHandler, context, Optional.of(fieldName), OntologyEnum.SharedProperty, value);
        }

        @Override
        public OntologyEnum getOntologyType() {
            return OntologyEnum.SharedProperty;
        }

        @Override
        public String getDisplayName() {
            return KEY_DISPLAY_NAME_SHARED_PROPERTY;
        }

        @Override
        public String shortComment() {
            return "定义可跨对象类型复用的共享属性";
        }
    }
}