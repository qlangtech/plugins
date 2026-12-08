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
package com.qlangtech.tis.plugin.ontology.impl.objtype;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.qlangtech.tis.extension.IPropertyType;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.ds.CMeta;
import com.qlangtech.tis.plugin.ds.ColumnMetaData;
import com.qlangtech.tis.plugin.ds.ElementCreatorFactory;
import com.qlangtech.tis.plugin.ds.ViewContent;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiConsumer;

/**
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/5/14
 * @see ObjectTypeProperties
 */
public class OntologyPropertyCreatorFactory implements ElementCreatorFactory<OntologyProperty> {

    private static final String KEY_NAME = "name";

    @Override
    public final String getTuplesKey() {
        return "_props";
    }

    @Override
    public CMeta.ParsePostMCols<OntologyProperty>
    parsePostMCols(IPropertyType propertyType, IControlMsgHandler msgHandler, Context context, String keyColsMeta,
                   JSONArray targetCols) {
        CMeta.ParsePostMCols<OntologyProperty> parseResult = new CMeta.ParsePostMCols<>();
        for (int i = 0; i < targetCols.size(); i++) {
            JSONObject o = (JSONObject) targetCols.get(i);
            parseResult.writerCols.add(OntologyPropertyJsonSerializer.deserialize(msgHandler, context, keyColsMeta, i
                    , o));
        }


        parseResult.validateFaild = context.hasErrors();
        if (parseResult.isVaild()) {

            Map<String, Collection<Integer>> duplicateCols = Maps.newHashMap();
            for (int i = 0; i < parseResult.writerCols.size(); i++) {
                OntologyProperty prop = parseResult.writerCols.get(i);
                if (prop == null || prop.name == null) {
                    continue;
                }
                Collection<Integer> sameKeys = duplicateCols.get(prop.name);
                if (sameKeys == null) {
                    sameKeys = Lists.newArrayList();
                    duplicateCols.put(prop.name, sameKeys);
                }
                sameKeys.add(i);
            }
            for (Map.Entry<String, Collection<Integer>> entry : duplicateCols.entrySet()) {
                if (entry.getValue().size() > 1) {
                    for (Integer duplicateIndex : entry.getValue()) {
                        msgHandler.addFieldError(context
                                , IFieldErrorHandler.joinField(keyColsMeta, Collections.singletonList(duplicateIndex)
                                        , KEY_NAME)
                                , IdentityName.MSG_ERROR_NAME_DUPLICATE);
                        parseResult.validateFaild = true;
                    }
                }
            }
        }
        return parseResult;
    }

    @Override
    public ViewContent getViewContentType() {
        return ViewContent.OntologyProps;
    }

    @Override
    public void appendExternalJsonProp(IPropertyType propertyType, JSONObject biz) {
        //ElementCreatorFactory.super.appendExternalJsonProp(propertyType, biz);
        ObjectTypeProfile objTypeProfile = OneStepOfMultiSteps.getPreviousStepInstance(ObjectTypeProfile.class, false);
        if (objTypeProfile != null) {
            // 创建流程：前一步已选绑定物理表，随 enum 附带列元数据作为属性列表初始行；
            // 更新流程没有「前一步实例」（objTypeProfile 为 null），物理表导入初始行不适用，
            // 该场景下已有属性由 item vals（cols）下发
            List<ColumnMetaData> cols =
                    Objects.requireNonNull(objTypeProfile.binding, "binding can not be null").resolveTabCols();
            biz.put(ColumnMetaData.KEY_COLS_METADATA
                    , cols.stream().map((col) -> {
                        DefaultOntologyProperty prop
                                = new DefaultOntologyProperty(col.getName(),col.isPk(),col.isNullable(),col.getComment(),OntologyType.convert(col.getType()));
//                        prop.name = col.getName();
//                        DefaultPropertyTypeRef dftType = new DefaultPropertyTypeRef();
//                        dftType.type = OntologyType.convert(col.getType()).getValue();
//                        prop.typeRef = dftType;
//                        prop.nullable = col.isNullable();
//                        prop.pk = col.isPk();
//                        prop.description = col.getComment();
                        return prop;
                    }).toList());
        }
        // 类型列下拉候选（ontologyTypes）：创建 / 更新两条流程都必须下发。曾经整个载荷都锁在
        // 创建流程分支里，更新流程（justGetItemRelevant 的 allStepDesc）拿不到该载荷：
        // 前端元组编辑器 OntologyProps 分支对缺失的 cols-metadata 兜底成 undefined 直接 NPE
        // （"reading 'map'"），即使不炸类型下拉也恒空
        biz.put("ontologyTypes", Option.toJson(OntologyType.availableTypes()));
    }

    @Override
    public OntologyProperty createDefault(JSONObject targetCol) {
        return new DefaultOntologyProperty();
    }

    @Override
    public OntologyProperty create(JSONObject targetCol, BiConsumer<String, String> errorProcess) {
        return createDefault(targetCol);
    }
}