package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;

/**
 * 对象属性配置
 * 变量值从某个 Object 变量中提取指定属性。
 *
 * <p>两个字段都是 SELECTABLE 并级联（2026-12，原为 INPUTTEXT 手填 —— 拼错不报错、
 * 只在取值期静默返回 null 的隐患）：
 * <ul>
 *   <li>{@link #objectVariableId} 候选 = 当前 module 全量 OBJECT_SET 型变量
 *       （含外部写入型 —— 被 widget 选中交互写回<b>单行</b>的变量正是本定义方式的典型上游，
 *       先例 timeline {@code selectionVar} 的候选口径）；</li>
 *   <li>{@link #propertyName} 候选跟随 {@link #objectVariableId} 联动：上游变量的
 *       {@code ObjectSetDefinitionConfig.objectType} 决定属性清单
 *       （复用 {@link WidgetOptionHelper#getObjectPropertyOptions}）。</li>
 * </ul>
 *
 * <p>⚠️ 上游变量的值必须是<b>单个对象</b>才有提取语义：查询型（object-set-definition）
 * 的 OBJECT_SET 变量前端不产出值（取数已收归各 widget 的 get_data），选它做上游
 * 只会恒取到 null —— 候选不排除它（外部写入型与查询型在变量清单上无构建期判据），
 * 由 help 文案提示；运行期空值走 {@code computeObjectProperty} 的既有 null 分支。
 */
public class ObjectPropertyConfig extends VariableDefinitionConfig {

  public static final String KEY_OBJECT_VARIABLE_ID = "objectVariableId";
  public static final String KEY_PROPERTY_NAME = "propertyName";

  /** 上游 Object 变量（候选 = 全量 OBJECT_SET 型变量；值须为单个对象） */
  @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
  public String objectVariableId;

  /** 从上游对象值中提取的属性名（候选跟随 objectVariableId 级联） */
  @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
  public String propertyName;

  /** 从上游变量值中取属性，纯前端操作 */
  @Override
  public boolean isBackendComputed() {
    return false;
  }

  /** 两段：「从哪个变量 ← 提取哪个属性」，都是短标识符，无需截断 */
  @Override
  public StringBuffer getConfigDescription() {
    StringBuffer d = new StringBuffer();
    return d.append("objVar:").append(literiaVal(this.objectVariableId))//
            .append(",prop:").append(literiaVal(this.propertyName));
  }

  @TISExtension
  public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

    public DefaultDescriptor() {
      super();
      // === objectVariableId：全量 OBJECT_SET 型变量候选（含外部写入型，理由见类注释）===
      this.registerSelectOptions(KEY_OBJECT_VARIABLE_ID, WidgetOptionHelper.getObjectSetVariableOptions());

      // === propertyName：初始为空（未选上游变量时无候选），真实候选由级联管道供给 ===
      this.registerSelectOptions(KEY_PROPERTY_NAME, Collections::emptyList);

      // === 级联管道：objectVariableId 变化 → 按「上游变量的对象类型」刷新 propertyName 候选 ===
      // fromField / toField 是同 descriptor 的两个普通字段（约束只管 fromField 同层普通字段），
      // 落点直落 propertyName；编辑态回放走 $pipe_field$propertyName 锚点，框架既有。
      this.valueChangePipe(KEY_OBJECT_VARIABLE_ID, KEY_PROPERTY_NAME)
              .render((pluginMeta, params) -> WidgetOptionHelper.getObjectPropertyOptions(
                      params.getString(KEY_OBJECT_VARIABLE_ID),
                      OntologyPluginMeta.createPluginMeta(pluginMeta)));
    }

    @Override
    public String getDisplayName() {
      return "Object Property";
    }

    @Override
    public String shortComment() {
      return "对象属性";
    }
  }
}
