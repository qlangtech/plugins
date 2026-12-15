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
package com.qlangtech.tis.plugin.datax.transformer.impl.valtransform;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;

import java.util.List;

/**
 * 无转化的空操作实现：宿主 UDF（如 Copy Field）evaluate 时走原值拷贝路径，
 * 行为等价于不设置值转化。作为宿主字段的默认实现（dftVal "none"），
 * 使「值转化」字段在表单上恒有明确形态（off/on 两态多态惯例，
 * 见 {@code TargetRowsCacheOff} / {@code SecondaryMetricOff} 先例）。
 *
 * @author: 百岁（baisui@qlangtech.com）
 * @create: 2026-12-15
 **/
public class NoneValTransform extends AbstractValTransform {

    @Override
    public boolean isNoop() {
        return true;
    }

    /**
     * 空操作实现不会被宿主调用（evaluate 以 {@link #isNoop()} 分流），
     * 一旦被调用说明宿主分流逻辑有漏洞，快速失败
     */
    @Override
    public String transformToString(Object fromVal) {
        throw new UnsupportedOperationException("none valTransform is a noop,evaluate shall not invoke me");
    }

    @Override
    public List<UDFDesc> getLiteria() {
        return Lists.newArrayList();
    }

    @TISExtension
    public static class DefaultDescriptor extends Descriptor<NoneValTransform>
            implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
        }

        @Override
        public String shortComment() {
            return "不做任何转化，原值拷贝";
        }

        @Override
        public String getDisplayName() {
            return "none";
        }
    }
}
