/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a copy of the
 * License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology.chatbi;

import com.qlangtech.tis.extension.Describable;

/**
 * 执行模式配置基类（07a §3.2）：判别 + 执行入口。基类不放任何公共参数字段。
 *
 * <p>
 * 三种模式各自拥有专属参数集（agent 预算三参数与 pipeline 无关）与专属行为，
 * 平铺类 + mode 枚举会把互斥参数混在一屏、分派靠 switch（多态体系旁挂同长度枚举
 * = 既定反模式），故多态化：判别由 descriptor 承担，模式相关行为封装进子类。
 * 不设 {@code ChatBIExecutor} 接口与工厂（无第二实现来源，纯间接层）。
 *
 * <p>
 * 落位说明：设计原稿放 core，因 config 配置类族在实现层（依赖方向约束）改落实现层，
 * 详见 {@link ExecutionContext} javadoc。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public abstract class ExecutionModeConfig implements Describable<ExecutionModeConfig> {

    /**
     * 本模式的执行入口；行为本体在 execute 包执行器类，子类一行委托。
     */
    public abstract ChatBIResult execute(ExecutionContext ctx);

    /**
     * 模式标识（SSE/trace 协议字段，07a §3.7）：pipeline/react/auto。
     */
    public abstract String modeToken();
}
