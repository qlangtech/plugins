package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

import java.io.Serializable;
import java.util.List;

/**
 * 饼图单个扇区的展示覆盖 —— {@code ChartPieWidget#segments} 的元素类
 * （{@code MULTI_DESCRIBLE_PLUGIN}，type-13），对标 Palantir Pie Chart 的
 * <i>Segment display</i>：对特定扇区覆盖图例文案 / 颜色 / 默认显隐。
 *
 * <h3>identity 为什么是 {@code label}</h3>
 * type-13 的行以 identity 字段定位（落盘 / 回填 / POST 线格式按键合并）。
 * Palantir 的 Segment value 也是构建者手填的分组取值 key，本设计同款：
 * {@code label} 直接填「Group by 属性的某个取值」（如 {@code 华东}），构建者换分组属性后
 * 旧行会悬挂失效 —— Palantir 同款语义，不做迁移。不引入独立 name 字段：单层 widget 里
 * name 与 label 必然相同，多一个字段只是噪音（PivotMetricConfig 拆 name/title 是因为
 * 多度量行要中文标题，这里 legendLabel 已承担显示覆盖，职责已分开）。
 *
 * <p><b>本类不得出现类型绕回 {@code PieSegmentConfig} 的 {@code @FormField} 字段</b>
 * —— DescriptorsJSON 无环检测，自嵌套会 StackOverflowError。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 * @see com.qlangtech.tis.plugin.ontology.workshop.widget.impl.pivottable.PivotMetricConfig 同构先例
 */
public class PieSegmentConfig implements Describable<PieSegmentConfig>, Serializable,
        IPluginStore.MultiDescribleElement {

    private static final long serialVersionUID = 1L;

    public static final String KEY_LABEL = "label";
    public static final String KEY_LEGEND_LABEL = "legendLabel";
    public static final String KEY_COLOR = "color";
    public static final String KEY_HIDE = "hide";

    /**
     * 扇区标签值（Group by 属性的取值）；同时是本行的 identity。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT,
            validate = {Validator.require})
    public String label;

    /**
     * 图例文案覆盖；留空显示原分组值。
     */
    @FormField(ordinal = 1, type = FormFieldType.INPUTTEXT)
    public String legendLabel;

    /**
     * 扇区颜色（Default / Static 两态多态）：Default 按序取调色板，Static 用指定色。
     */
    @FormField(ordinal = 2)
    public AbstractSegmentColor color = new DefaultSegmentColor();

    /**
     * 隐藏该扇区：命中行在图例中默认不勾选、扇区不画（前端消费，服务端不过滤数据）。
     */
    @FormField(ordinal = 3, type = FormFieldType.ENUM)
    public Boolean hide = Boolean.FALSE;

    /**
     * XStream 反序列化不跑构造器与字段初值：早于字段新增落盘的行里可能缺失，补默认值。
     */
    private Object readResolve() {
        if (this.color == null) {
            this.color = new DefaultSegmentColor();
        }
        if (this.hide == null) {
            this.hide = Boolean.FALSE;
        }
        return this;
    }

    @Override
    public String identityValue() {
        return this.label;
    }

    @TISExtension
    public static class DefaultDescriptor
            extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<PieSegmentConfig> {

        public DefaultDescriptor() {
            super();
        }

        @Override
        public String getDisplayName() {
            return "Pie Segment Config";
        }

        @Override
        public String shortComment() {
            return "扇区";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // width 是百分比，合计 100；至少一列可点击（框架硬要求，点开行编辑面板）
            return Lists.newArrayList(
                    new ColConfig(KEY_LABEL, 35).setClickable(),
                    new ColConfig(KEY_LEGEND_LABEL, 30),
                    new ColConfig(KEY_COLOR, 20),
                    new ColConfig(KEY_HIDE, 15));
        }
    }
}
