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
package com.qlangtech.tis.plugin.ontology.workshop.ai;

/**
 * 本体缺失异常 —— GraphRAG 检索未命中任何 ObjectType 时抛出。
 *
 * <p>v1 约束：AI 生成流程只复用已有本体定义，不隐式创建 ObjectType。
 * 空结果时 fail fast，消息引导用户先在本体模块定义实体。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class MissingOntologyException extends RuntimeException {

    public MissingOntologyException(String ontologyDomainId, String requirementDesc) {
        super("本体域 [" + ontologyDomainId + "] 中未检索到与需求相关的对象类型定义。"
                + "本流程不会创建新的对象类型，请先在本体模块中定义相关实体（如订单、客户等）"
                + "后再使用 AI 生成功能。需求描述: " + abbreviate(requirementDesc));
    }

    private static String abbreviate(String requirementDesc) {
        if (requirementDesc == null) {
            return "";
        }
        return requirementDesc.length() > 50
                ? requirementDesc.substring(0, 50) + "..." : requirementDesc;
    }
}
