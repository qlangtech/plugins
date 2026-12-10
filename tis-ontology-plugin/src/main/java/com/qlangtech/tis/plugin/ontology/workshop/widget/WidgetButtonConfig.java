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
package com.qlangtech.tis.plugin.ontology.workshop.widget;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementLiteria;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ontology.workshop.model.ConditionalVisibilityConfig;
import com.qlangtech.tis.plugin.utils.InputColor;

import java.io.Serializable;
import java.util.List;

/**
 * {@link com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ButtonGroupWidget} 里的一颗按钮。
 *
 * <p>字段集合与前端 {@code button-group.component.ts} 的模板逐字对应
 * （{@code btn.type} / {@code btn.color} / {@code btn.size} /
 * {@code btn.leftIcon} / {@code btn.rightIcon} / {@code btn.text} /
 * {@code btn.conditionalVisibility} / {@code btn.onClick}），前端无需做字段重命名。
 *
 * <p>与 {@link WidgetColumnConfig} / {@link WidgetActionConfig} 同属
 * {@code MultiDescribleElement} 一族 —— 由 {@code MULTI_DESCRIBLE_PLUGIN} + {@code desClazz}
 * 驱动子表单渲染，无需自定义行编辑器。
 *
 * <h3>枚举常量名的尾下划线</h3>
 * {@code default} 是 Java 关键字，无法作枚举常量名，故写作 {@link ButtonType#default_} /
 * {@link ButtonSize#default_}；前端渲染到 Ant Design 的 {@code nzType} / {@code nzSize} 前
 * 统一经 {@code antdToken()} 去掉尾下划线。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/9/19
 */
public class WidgetButtonConfig implements Describable<WidgetButtonConfig>, Serializable, IPluginStore.MultiDescribleElement, MultiDescribleElementLiteria {

    private static final long serialVersionUID = 1L;

    /**
     * 按钮文案，同时作为子表单行的唯一标识
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String text;

    /**
     * 按钮形态
     */
    @FormField(ordinal = 1, type = FormFieldType.ENUM)
    public ButtonType type = ButtonType.default_;

    /**
     * 按钮颜色（Palantir 的「Button color」）：一个十六进制色值，留空 = 沿用按钮形态自带的配色。
     * <p>
     * 走 {@link FormFieldType#Color} —— 取色器与十六进制格式校验都由框架统一提供，
     * 不再需要插件侧的颜色类型。
     */
    @FormField(ordinal = 2, type = FormFieldType.Color)
    public InputColor color;

    /**
     * 按钮尺寸
     */
    @FormField(ordinal = 3, type = FormFieldType.ENUM)
    public ButtonSize size = ButtonSize.default_;

    /**
     * 图标（Ant Design 图标名），文案左侧
     */
    @FormField(ordinal = 4, type = FormFieldType.ENUM)
    public IEndTypeGetter.EndType leftIcon;

    /**
     * 图标（Ant Design 图标名），文案右侧
     */
    @FormField(ordinal = 5, type = FormFieldType.ENUM)
    public IEndTypeGetter.EndType rightIcon;

    /**
     * 条件可见性：随某个变量真假改变按钮的呈现（off 则恒显示，默认 off）
     */
    @FormField(ordinal = 6, validate = {Validator.require})
    public ConditionalVisibilityConfig conditionalVisibility;

    /**
     * 点击行为（四型多态，见 {@link WidgetClickAction}）
     */
    @FormField(ordinal = 7)
    public WidgetClickAction onClick;

    @FormField(ordinal = 8)
    public Integer order;

    @Override
    public String identityValue() {
        return this.text;
    }

    @Override
    public List<UDFDesc> getLiteria() {
        return onClick.getLiteria();
    }

    /**
     * 按钮形态；取值固定，硬编码于此（CLAUDE.md 原则二：固定取值用 ENUM）
     */
    public enum ButtonType implements DescriptorUseableShortComment {
        primary("主按钮：页面主操作"),
        default_("次按钮：默认样式"),
        dashed("虚线按钮"),
        text("文字按钮：无边框背景"),
        link("链接按钮：呈现为文字链接");

        public final String label;

        ButtonType(String label) {
            this.label = label;
        }

        @Override
        public String shortComment() {
            return this.label;
        }
    }

    /**
     * 按钮尺寸；取值固定，硬编码于此
     */
    public enum ButtonSize implements DescriptorUseableShortComment {
        large("大"), default_("中"), small("小");

        public final String label;

        ButtonSize(String label) {
            this.label = label;
        }

        @Override
        public String shortComment() {
            return this.label;
        }
    }

    @TISExtension
    public static class DftDescriptor extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<WidgetButtonConfig> {
        @Override
        public String getDisplayName() {
            return "Button";
        }

        @Override
        protected RowDragDropCfg isEnableRowDragDrop() {
            return new RowDragDropCfg(true, "order");
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            return Lists.newArrayList(new ColConfig("text", 24).setClickable(), ColConfig.literiaDescCol());
        }

        @Override
        public String shortComment() {
            return "按钮";
        }
    }
}
