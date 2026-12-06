package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;

import java.util.Collections;

/**
 * 对象集合聚合配置
 * 变量值通过对一个 Object Set 进行聚合计算得出
 *
 * <p>三字段形态（2026-12 改造，先例 {@link ObjectPropertyConfig} 同款）：
 * <ul>
 *   <li>{@link #objectSetVariableId} 候选 = 当前 module 全量 OBJECT_SET 型变量
 *       （{@link WidgetOptionHelper#getObjectSetVariableOptions()}，FieldRefConfig 形态，
 *       「配置」hyperlink creator 与选项均惰性构建）；</li>
 *   <li>{@link #propertyType} 候选跟随 {@link #objectSetVariableId} 联动：上游变量的
 *       {@code ObjectSetDefinitionConfig.objectType} 决定属性清单
 *       （复用 {@link WidgetOptionHelper#getObjectPropertyOptions(String, OntologyPluginMeta)}）
 *       —— 原为 INPUTTEXT 手填，拼错不报错、只在取值期静默返回 null；</li>
 *   <li>{@link #aggregationType} 改为 {@link FormFieldType#ENUM} + {@link AggregationType}
 *       枚举：选项由框架 {@code OptionWithEndType.createEnumOptions()} 反射生成
 *       （label=常量名、中文说明走 shortComment→help），不再手写候选 Supplier。</li>
 * </ul>
 */
public class ObjectSetAggregationConfig extends VariableDefinitionConfig {

  public static final String KEY_OBJECT_SET_VARIABLE_ID = "objectSetVariableId";
  public static final String KEY_PROPERTY_TYPE = "propertyType";

  /** 聚合哪个对象集变量（候选 = 全量 OBJECT_SET 型变量） */
  @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
  public String objectSetVariableId;

  /** 对象集元素的哪个属性参与聚合（候选跟随 objectSetVariableId 级联） */
  @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
  public String propertyType;

  @FormField(ordinal = 2, type = FormFieldType.ENUM, validate = {Validator.require})
  public AggregationType aggregationType;

  /** 大规模聚合放后端，避免前端内存压力 */
  @Override
  public boolean isBackendComputed() {
    return true;
  }

  /** 三段：聚合哪个集合的哪个属性、用什么聚合方式，都是短标识符，无需截断。
   * aggregationType 可能因 XStream 反序列化为 null，须判空取 name。 */
  @Override
  public StringBuffer getConfigDescription() {
    StringBuffer d = new StringBuffer();
    return d.append("ObjSet:").append(literiaVal(this.objectSetVariableId))//
            .append(",prop:").append(literiaVal(this.propertyType))//
            .append(",agg:").append(literiaVal(//
                    this.aggregationType != null ? this.aggregationType.name() : null));
  }

    @TISExtension
  public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

    public DefaultDescriptor() {
      super();
      // === objectSetVariableId：全量 OBJECT_SET 型变量候选（收 FieldRefConfig，构造零重逻辑、
      // creator/选项均运行期首次访问时惰性构建）===
      this.registerSelectOptions(KEY_OBJECT_SET_VARIABLE_ID, WidgetOptionHelper.getObjectSetVariableOptions());

      // === propertyType：初始为空（未选源变量时无候选），真实候选由级联管道供给 ===
      this.registerSelectOptions(KEY_PROPERTY_TYPE, Collections::emptyList);

      // === 级联管道：objectSetVariableId 变化 → 按「源变量的对象类型」刷新 propertyType 候选 ===
      // fromField / toField 是同 descriptor 的两个普通字段（约束只管 fromField 同层普通字段），
      // 落点直落 propertyType；编辑态回放走 $pipe_field$propertyType 锚点，框架既有。
      this.valueChangePipe(KEY_OBJECT_SET_VARIABLE_ID, KEY_PROPERTY_TYPE)
              .render((pluginMeta, params) -> WidgetOptionHelper.getObjectPropertyOptions(
                      params.getString(KEY_OBJECT_SET_VARIABLE_ID),
                      OntologyPluginMeta.createPluginMeta(pluginMeta)));

      // aggregationType 是 FormFieldType.ENUM：候选由框架反射 AggregationType 常量生成
      // （label=常量名、help=shortComment），不注册 selectOptions
    }

    @Override
    public String getDisplayName() {
      return "ObjectSet Aggregation";
    }

    @Override
    public String shortComment() {
      return "集合聚合";
    }
  }

  /**
   * 聚合方式。下拉选项由框架反射生成：label=常量名、help=shortComment 中文说明，
   * 选项 val 与落盘值都是常量名（保证能反序列化回枚举实例）——不要在 .json 里写
   * {@code enum} 数组，那会绕过反射、丢掉说明派生。
   */
  public enum AggregationType implements DescriptorUseableShortComment {

    count("计数") /* 不依赖属性，propertyType 可任选 */, sum("求和"), average("平均值"), min("最小值"), max("最大值"),
    approx_unique("近似唯一值");

    private final String shortComment;

    AggregationType(String shortComment) {
      this.shortComment = shortComment;
    }

    @Override
    public String shortComment() {
      return this.shortComment;
    }

    /**
     * 映射到数据库端聚合下推的函数枚举（{@code AggregationCriteria.addMetric} 的入参）。
     *
     * <p>映射的唯一出处（原落在 {@code GroupMetricConfig#toAggregationFunc}，随
     * {@code variable_compute} 端点引入第二个消费方后上收到枚举本身，GroupMetricConfig
     * 改为委托）：<b>穷尽 switch、无 default</b>（先例 {@code PivotMetricConfig#toAggregationFunc}），
     * 枚举新增常量时此处编译报错，是被强制跟进的演进路径而非静默漏映射。
     */
    public AggregationFunc toAggregationFunc() {
      return switch (this) {
        case count -> AggregationFunc.COUNT;
        case sum -> AggregationFunc.SUM;
        case average -> AggregationFunc.AVG;
        case min -> AggregationFunc.MIN;
        case max -> AggregationFunc.MAX;
        case approx_unique -> AggregationFunc.APPROX_CARDINALITY;
      };
    }
  }
}
