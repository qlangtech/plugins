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
package com.qlangtech.tis.plugin.ontology.impl.function;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;

/**
 * Function 类型
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/2
 */
public enum FunctionType implements DescriptorUseableShortComment {

    /**
     * 只读查询函数，用于查询和计算，不修改数据
     */
    QUERY("只读查询函数，用于查询和计算，不修改数据"),

    /**
     * 写入函数，可以修改本体数据（创建、更新、删除对象）
     */
    ONTOLOGY_EDIT("写入函数，可以修改本体数据（创建、更新、删除对象）");

    private final String shortComment;

    FunctionType(String shortComment) {
        this.shortComment = shortComment;
    }

    @Override
    public String shortComment() {
        return this.shortComment;
    }
}
