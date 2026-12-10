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
package com.qlangtech.tis.plugin.ontology.impl.infer.validation;

import com.qlangtech.tis.plugin.ontology.impl.infer.InferOntologyFromLLMStep3Prompt;

/**
 * Linker 推断数据验证的三项开关（取自 {@link InferOntologyFromLLMStep3Prompt}）。
 *
 * <p>随向导每次保存（含恢复）刷新到 per-domain 缓存单例上，开关改动即时生效。
 * 向导上下文缺省时用 {@link #DEFAULT}。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public record ValidationConfig(boolean enableDataValidation, boolean autoDeselectWeak, boolean llmCoincidenceJudge) {

    public static final ValidationConfig DEFAULT = new ValidationConfig(true, false, false);

    public static ValidationConfig of(InferOntologyFromLLMStep3Prompt step3Prompt) {
        if (step3Prompt == null) {
            return DEFAULT;
        }
        return new ValidationConfig(step3Prompt.enableDataValidation, step3Prompt.autoDeselectWeak,
                step3Prompt.llmCoincidenceJudge);
    }
}
