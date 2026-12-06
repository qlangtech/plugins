package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import org.apache.commons.lang3.StringUtils;

/**
 * 静态值配置
 * 变量直接由用户指定的固定值决定
 *
 * <h3>value 怎么填（按变量类型分档）</h3>
 *
 * <p>静态值<b>不走后端计算</b>（{@link #isBackendComputed()} 返回 {@code false}）：落盘后由
 * 前端 {@code variable.service.ts#computeStatic} 将 value <b>原样字符串透传</b>
 * （刻意不 {@code JSON.parse} —— {@code ??} 而非 {@code ||} 连 {@code 0} / {@code false} /
 * {@code ''} 这些假值都保得住），变量值就是这串文本本身。因此 value 填什么，
 * 取决于<b>下游消费方怎么解析这个变量的值</b>，按变量类型分档：
 *
 * <table border="1">
 *   <caption>value 填写口径</caption>
 *   <tr><th>变量类型</th><th>value 填法</th><th>示例</th></tr>
 *   <tr><td>STRING / DATE / TIMESTAMP / NUMERIC / BOOLEAN 等标量</td>
 *       <td>纯文本标量即可（纯文本本身就是合法的 JSON 标量），下游按各自口径解析
 *           （如日期串走 {@code new Date()}、数字串走 {@code Number()}）</td>
 *       <td>{@code 2026-12-04}、{@code 100}、{@code true}</td></tr>
 *   <tr><td>ARRAY / STRUCT</td>
 *       <td><b>必须</b>是合法的 JSON 数组 / 对象字面量 —— 消费方会显式 {@code JSON.parse}</td>
 *       <td>{@code [1,2,3]}</td></tr>
 *   <tr><td>OBJECT_SET_FILTER</td>
 *       <td>过滤谓词的 JSON 数组（{@code object-set-filter.model.ts#toOntologyFilters}
 *           解析），元素形如 {@code {"property":"status","operator":"equals","value":"实盘"}}</td>
 *       <td>{@code [{"property":"status","operator":"equals","value":"实盘"}]}</td></tr>
 * </table>
 *
 * <p><b>最常见的误用</b>：给标量变量把 value 填成 {@code {"value":"2026-12-04"}} 这样的
 * JSON 对象 —— 消费方拿到的是整串文本，按标量口径解析只会得到 null（如
 * {@code GanttChartWidget.timelineStartVar} 的 {@code toEpochMs}）。「value 须符合 JSON
 * 格式」这条备注只对复合类型变量成立；标量场景纯文本即是合法 JSON。
 *
 * <p>另一个时区口径：纯日期串（{@code 2026-12-04}）由前端 {@code new Date()} 按
 * <b>本地时区零点</b>解析 —— 拿它当 TIMESTAMP 用会有整日偏差，时间戳场景请填带时间的
 * ISO 串（{@code 2026-12-04T09:30:00}）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 */
public class StaticConfig extends VariableDefinitionConfig {

  @FormField(ordinal = 0, type = FormFieldType.TEXTAREA, validate = {Validator.require})
  public String value;

  /** 静态值无需计算，前端直接取用 */
  @Override
  public boolean isBackendComputed() {
    return false;
  }

  /**
   * 仅一段 {@code value}：静态值本身就是有效载荷。ARRAY/STRUCT 变量的 value 可能是
   * 整段 JSON，截断保一行内可读（说明出现在 select 选项辅助文案里，须精简）。
   */
  @Override
  public StringBuffer getConfigDescription() {
    return new StringBuffer("value:").append(StringUtils.abbreviate(literiaVal(this.value), 64));
  }

  @TISExtension
  public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {
    @Override
    public String getDisplayName() {
      return "Static";
    }

    @Override
    public String shortComment() {
      return "静态值";
    }
  }
}
