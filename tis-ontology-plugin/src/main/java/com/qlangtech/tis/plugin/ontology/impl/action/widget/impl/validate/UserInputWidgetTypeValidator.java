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

package com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.validate;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementLiteria;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

import java.util.Collections;
import java.util.List;

/**
 * 用户输入控件的取值校验规则行（{@code MULTI_DESCRIBLE_PLUGIN} 元素插件基类）。
 *
 * <p>挂在 {@code InputTextWidget#validators} 等列表字段下，两个多态派生类：
 * <ul>
 *   <li>{@link PresetValidator}：从 {@link Validator} 内置规则里多选，选中项被
 *       {@code ActionFormDescriptorBuilder} 拼进生成 groovy 的 {@code @FormField(validate=[...])}
 *       注解属性（内核 {@code PropertyType#getValidator} 合并执行，<b>不生成脚本</b>）；</li>
 *   <li>{@link RegexValidator}：自定义正则 + 出错文案，由控件的
 *       {@code generateParamVaildateScript} 生成校验脚本。</li>
 * </ul>
 *
 * <p>建模完全仿 {@code ActionType} 族：identity 字段放抽象基类、共享无注解的
 * Descriptor 基类、派生类各自携带 {@code @TISExtension} 嵌套 Descriptor。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 * @see com.qlangtech.tis.plugin.ontology.impl.action.widget.impl.InputTextWidget 宿主
 */
public abstract class UserInputWidgetTypeValidator
        implements Describable<UserInputWidgetTypeValidator>, IPluginStore.MultiDescribleElement,
        MultiDescribleElementLiteria {

    public static final String KEY_NAME = "name";

    /**
     * 规则名称，本行的记录键（identity）。
     *
     * <p>为什么必须让用户手填而不是自动生成：前端以 identity 字段的<b>值</b>作
     * {@code descVal.vals} 的 key，同值即<b>静默覆盖</b>；自动生成的值在「服务端反序列化 /
     * 前端新增行」两条链路上都拿不到稳定值。
     *
     * <p>刻意不加 {@code Validator.identity}：该校验器只允许 {@code [A-Z\da-z_\-]+}，
     * 会拒绝「工单编号格式」这种天然是中文的行名。
     *
     * <p>{@code ordinal = -1}：排在各子类自己的字段（0 起）之前，避免与子类 ordinal 撞区间。
     */
    @FormField(identity = true, ordinal = -1, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String name;

    @Override
    public String identityValue() {
        return this.name;
    }

    /**
     * 本行贡献的「内置校验规则」，拼进生成 groovy 的 {@code @FormField.validate} 注解属性
     * （服务端 {@code PropertyType#getValidator} 合并执行，无需生成脚本）。
     * 基类默认空，{@link PresetValidator} 覆写。
     */
    public List<Validator> presetValidators() {
        return Collections.emptyList();
    }

    /**
     * 校验规则行的基础 Descriptor，两个派生类的 Descriptor 共同继承。
     *
     * <p>刻意<b>不</b>标 {@code @TISExtension}：注解只出现在派生类的嵌套 DftDescriptor 上，
     * 否则两个 impl 撞同一个 {@code getId()}（基类 SimpleName），前端多态选择器就废了。
     */
    public static abstract class BasicValidatorDescriptor
            extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<UserInputWidgetTypeValidator> {

        @Override
        public final ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        /**
         * 规则表格只列「规则名称」一列：其余字段（{@code rules}/{@code regex}/{@code errorMsg}）
         * 都是各派生类自己的多态载荷，列出来对另一派生类的行就是永远空白的列。
         * 多态载荷经 {@link MultiDescribleElementLiteria#getLiteria()} 从
         * {@link ColConfig#literiaDescCol()} 虚拟列透出。
         */
        @Override
        public final List<ColConfig> colsConfig() {
            return Lists.newArrayList(
                    new ColConfig(KEY_NAME, 25).setClickable()
                    , ColConfig.literiaDescCol());
        }

        @Override
        public int maxHeight() {
            return 300;
        }
    }
}
