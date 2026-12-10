package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.thoughtworks.xstream.converters.Converter;
import com.thoughtworks.xstream.converters.MarshallingContext;
import com.thoughtworks.xstream.converters.UnmarshallingContext;
import com.thoughtworks.xstream.io.HierarchicalStreamReader;
import com.thoughtworks.xstream.io.HierarchicalStreamWriter;

import java.io.Serializable;
import java.util.Collections;

/**
 * 指标取值变量类型的抽象基类（string / number 两态多态）—— 2026-12 由
 * {@code MetricConfig.ValueType} 枚举 + 平铺在指标行上的 {@code valueVariable} /
 * {@code numericFormatting} 改造而来。
 *
 * <p>原先三者是三个独立字段，但它们<b>强相关</b>：数值类型才有数值格式化可言，
 * 且两档类型各自应只列出匹配档位的变量候选（字符串指标选到数值变量、反之亦然，
 * 全靠使用者自己记住）。枚举表达不了「哪些配置属于哪种类型」，改为多态后：
 * <ul>
 *   <li>{@link StringValueType} —— 字符串变量，候选只列 STRING 档；</li>
 *   <li>{@link NumberValueType} —— 数值变量，候选只列 NUMERIC 档，并承载
 *       {@link AbstractNumericFormatting}（字符串实现没有它，表单层面不可表示）。</li>
 * </ul>
 *
 * <h3>为什么 valueVariable 在基类</h3>
 * 两个实现都有它（与 {@code AbstractSeriesAggregation.property} 同一取舍）：基类一次声明，
 * 子类不重复占 ordinal。基类声明了 {@code @FormField}，所以<b>必须有 .json</b>
 * （资源加载按祖先链合并，见 {@code AbstractSeriesAggregation} 类注释）。
 *
 * <h3>为什么候选注册在各实现 descriptor</h3>
 * 两档候选集合不同（{@code WidgetOptionHelper.getFieldRefConfig(VariableType.STRING)}
 * 与 {@code …(VariableType.NUMERIC)}），没法共用。基类 {@link BasicDescriptor} 只登记空表
 * 兜底 —— SELECTABLE 字段未注册会让 {@code DescriptorsJSON#getSelectOptions} 抛异常、
 * 整张表单打不开；实现构造器 put 同名键覆盖兜底。
 *
 * <h3>存量落盘</h3>
 * 旧指标行的 {@code valueVariable} / {@code numericFormatting} 元素由宿主 store
 * （{@code WorkshopWidgetStore}）omitField 静默丢弃；旧 {@code <valueType>} 枚举串的
 * 读取行为由 {@code TestMetricValueTypePolymorphicMigration} 探针钉住。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 * @see AbstractSeriesAggregation 基类字段 + BasicDescriptor 同构先例
 */
public abstract class AbstractMetricValueType
        implements Describable<AbstractMetricValueType>, Serializable {

    private static final long serialVersionUID = 1L;

    public static final String KEY_VALUE_VARIABLE = "valueVariable";

    /**
     * 指标取值来源变量；候选按实现分档注册（字符串 / 数值），
     * 都带「配置」hyperlink creator（{@code PluginExtraProps.FieldRefConfig}）。
     */
    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String valueVariable;

    public abstract static class BasicDescriptor extends Descriptor<AbstractMetricValueType> {

        public BasicDescriptor() {
            super();
            // 兜底注册：真实候选由各实现 descriptor 按变量档位覆盖（STRING / NUMERIC）。
            // 挂在抽象基类上，新增实现漏注册时至少不炸整张表单。
            this.registerSelectOptions(KEY_VALUE_VARIABLE, Collections::emptyList);
        }
    }

    /**
     * 存量枚举形态（{@code <valueType>NUMBER</valueType>}）的读侧转换器 —— 2026-12 枚举 →
     * 多态的同名字段换类型迁移兜底。
     *
     * <p>没有它，旧指标行在反序列化到本抽象类型时抛 {@code InstantiationException: Cannot
     * construct type}，整个 module 加载直接失败（已由
     * {@code TestMetricValueTypePolymorphicMigration} 探针实证）。转换器按旧枚举串还原
     * 对应档位实现 —— <b>STRING 指标不会静默漂成 NUMBER</b>（比
     * {@code addDefaultImplementation} 单向兜底保真）；认不出的串兜 {@link NumberValueType}
     * （主场景档）。新形态落盘带 {@code class} 属性、按运行时类型走各自的反射转换器，
     * 本转换器只在「无 class 属性 + 文本内容」的旧形态上被命中。
     *
     * <p>注册在 {@code WorkshopWidgetStore} 的 static 块（与 omitField 同一批），以高于
     * {@code TISCompositConvert} 的优先级注册；仅声明 {@code canConvert} 本抽象类型，
     * 不影响其它类的转换路径。
     */
    public static class LegacyEnumShapeConverter implements Converter {

        @Override
        public boolean canConvert(Class type) {
            return AbstractMetricValueType.class == type;
        }

        @Override
        public void marshal(Object source, HierarchicalStreamWriter writer, MarshallingContext context) {
            // 本类型不会被实例化、因此永远不会被选中 marshal；真走到这里说明转换器被误注册/误声明
            throw new IllegalStateException("legacy enum shape is read-only, source:" + source);
        }

        @Override
        public Object unmarshal(HierarchicalStreamReader reader, UnmarshallingContext context) {
            String legacy = reader.getValue();
            if ("STRING".equals(legacy)) {
                return new StringValueType();
            }
            // NUMBER / 空 / 认不出的串都兜数值档：数值指标是主场景（与 Java 初值口径一致）
            return new NumberValueType();
        }
    }
}
