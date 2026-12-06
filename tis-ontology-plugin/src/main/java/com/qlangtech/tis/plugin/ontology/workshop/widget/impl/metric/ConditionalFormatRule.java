package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.metric;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.utils.InputColor;

import java.io.Serializable;
import java.util.List;

/**
 * 条件格式化规则。
 *
 * <p>一条规则 = 「匹配条件 + 命中后套用的样式」。规则按列表顺序求值，<b>首条命中生效</b>；
 * {@link MatchMode#ALWAYS} 用作兜底（Palantir 的 otherwise 规则），不参与比较、恒命中。
 *
 * <h3>为什么 {@code name} 必须是 identity</h3>
 * identity 值会作为子表单行的主键被下发（{@code DescriptorsJSON} 的 {@code pkField}）、
 * 并在落盘/回填时用于定位行。不能拿比较值顶替：
 * {@code Validator.identity} 的字符集是 {@code [A-Z\d a-z_\-]+}，
 * {@code "<= 0"} 这样的比较值含空格与比较符，会被直接拒掉。
 *
 * <h3>比较符为什么是多态 Describable</h3>
 * 比较符与比较参数（操作数 / 区间上下界）强相关：单值比较带 {@code operand}、
 * 区间比较带 {@code lowerBound} / {@code upperBound}、IS_NULL / IS_NOT_NULL 无操作数。
 * 参数随 {@link AbstractComparator} 实现走，规则行上不再有平铺的参数字段，
 * 也就不存在「选了 IS_NULL 却还填着 operand」的矛盾态。
 * 字符串比较符仅在 {@link AbstractMetricValueType} 字符串档下有意义。
 *
 * <h3>颜色为什么是 {@link InputColor}</h3>
 * 文本色 / 背景色 / 趋势线色各是一个自由的十六进制色值，三个都<b>可以为空</b> ——
 * 空值表示<b>不改变</b>该处颜色。格式校验与取色器由 {@code FormFieldType.Color} 统一提供
 * （框架的 {@code HexColorValidator}），本类不再需要自己的校验方法，也不会出现
 * 「选了预设色还填着十六进制」这类自相矛盾的状态。
 *
 * <h3>图标为什么是 {@link IEndTypeGetter.EndType}</h3>
 * 该枚举的 {@code val} 同时是合法的 Ant Design 图标名（{@code IEnumTypeSer} 让表单线与
 * 存储都用 {@code val} 而不是常量名），前端 {@code <i nz-icon [nzType]>} 可直接渲染；
 * 写成自由文本的话，拼错只会静默渲染成空图标。
 *
 * @author 百岁 (baisui@qlangtech.com)
 */
public class ConditionalFormatRule implements Describable<ConditionalFormatRule>, Serializable,
        IPluginStore.MultiDescribleElement {

    private static final long serialVersionUID = 1L;

    /** 规则名，仅用于在列表中区分各条规则（同时是子表单行的 identity） */
    @FormField(identity = true,ordinal = 0,type = FormFieldType.INPUTTEXT,validate = {Validator.require})
    public String name;

    @FormField(ordinal = 1, type = FormFieldType.ENUM)
    public MatchMode matchMode = MatchMode.STANDARD;

    @FormField(ordinal = 2, validate = {Validator.require})
    public AbstractComparator comparator = new LessThanOrEqualsComparator();

    // ordinal 3 / 4 / 5 留空：原 operand / lowerBound / upperBound 已下沉到 comparator 多态实现
    // （AbstractSingleOperandComparator.operand / AbstractRangeComparator.lowerBound + upperBound）。
    // 按 WorkshopWidget 既有约定，删字段后序位留空、不重排。

    /** 文本颜色；留空 = 不改变 */
    @FormField(ordinal = 6, type = FormFieldType.Color)
    public InputColor color;

    /** 背景颜色；留空 = 不改变 */
    @FormField(ordinal = 7, type = FormFieldType.Color)
    public InputColor backgroundColor;

    /**
     * 趋势线（sparkline）颜色；留空 = 不改变。
     * <p>
     * 仅当卡片布局启用了时间序列可视化（{@link CardLayout#visualization}）时才有渲染对象。
     */
    @FormField(ordinal = 8, type = FormFieldType.Color)
    public InputColor sparklineColor;

    /**
     * 命中后显示在数值旁的图标；留空 = 不显示。
     * <p>
     * json 里用 {@code enumMode: model_assist}：该枚举常量近 800 条，走弹出式搜索面板，
     * 避免把全部图标塞进表单首屏 JSON。
     */
    @FormField(ordinal = 9,type = FormFieldType.ENUM)
    public IEndTypeGetter.EndType icon;

    /**
     * 规则优先级。子表单支持拖拽排序（见描述符的 {@code isEnableRowDragDrop}），
     * 前端读取时按本字段升序排序后求值。
     */
    @FormField(ordinal = 10,type = FormFieldType.INT_NUMBER)
    public Integer order = 0;

    @Override
    public String identityValue() {
        return this.name;
    }

    private Object readResolve() {
        // XStream 反序列化不跑构造器 / 字段初值，null 防御兜成默认实现（口径同 MetricConfig.readResolve）
        if (this.comparator == null) {
            this.comparator = new LessThanOrEqualsComparator();
        }
        return this;
    }

    /**
     * 匹配方式。
     * <p>
     * 实现 {@link DescriptorUseableShortComment} 后，选项由服务端反射枚举常量生成
     * （label = 常量名，help = {@code shortComment()}），json 资源里不再声明 {@code enum}。
     */
    public enum MatchMode implements DescriptorUseableShortComment {
        /** 按 {@link #comparator} / 操作数比较 */
        STANDARD("按条件匹配"),
        /** 兜底规则：恒命中，通常放在列表末位 */
        ALWAYS("始终匹配");

        private final String comment;

        MatchMode(String comment) {
            this.comment = comment;
        }

        @Override
        public String shortComment() {
            return this.comment;
        }
    }

    @TISExtension
    public static class DefaultDescriptor extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<ConditionalFormatRule> {

        @Override
        public String getDisplayName() {
            return "Conditional Format Rule";
        }

        @Override
        public String shortComment() {
            return "条件格式规则";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // comparator 已多态化（嵌套 Describable），type-13 表格 cellText 对嵌套字段取不到值，
            // 渲染恒为空串（口径同 MetricConfig.DefaultDescriptor 的 valueType 注释）；
            // 比较类型摘要在编辑面板里看。
            // width 是百分比（见前端 MultiChildViewDescriptor.colWidth），三列合计 100
            return Lists.newArrayList(
                    new ColConfig("name", 40).setClickable(),
                    new ColConfig("matchMode", 30),
                    new ColConfig("order", 30));
        }

        @Override
        protected RowDragDropCfg isEnableRowDragDrop() {
            // 规则顺序即优先级（首条命中），必须允许拖拽重排
            return new RowDragDropCfg(true, "order");
        }
    }
}
