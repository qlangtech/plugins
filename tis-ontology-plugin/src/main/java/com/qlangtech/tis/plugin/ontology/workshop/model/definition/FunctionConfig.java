package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyFunction;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.function.DefaultOntologyFunction;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 函数计算配置
 * 变量值由后端 Function 执行引擎计算得出
 *
 * <p>{@link #functionId} 是 {@code SELECTABLE}，候选 = 当前本体域已注册的全部 Function
 * （{@code WidgetOptionHelper#getOntologyFunctionOptions()}，value 即
 * {@code DefaultOntologyFunction#identityValue()}）。
 *
 * <p>{@link #inputs} 的行集由 {@code functionId} 级联派生（descriptor 构造器里的
 * {@code valueChangePipe}，Shape-1 整表重建）：换选函数时按所选函数声明的形参
 * （{@code FunctionImplementation#inputParameters}）重建绑定行，行元素是
 * {@link FunctionInputBindingConfig}——其中 {@code parameter} 即行 identity，
 * 因此同名形参上已选的源变量在重建后保留。
 *
 * <p>inputs 列表中的每行还定义了一个参数绑定：
 * <ul>
 *   <li><b>parameter</b> — 传递给 Function 执行引擎的<em>参数名</em>，值域被级联约束在
 *       所选函数已声明的形参内（enumerable 勾选候选 + 整表重建双重保证）</li>
 *   <li><b>variableId</b> — 提供参数值的源变量名，指向同一个 Workshop Module 中其他
 *       {@link com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable} 实例。
 *       系统通过此名获取该变量的当前值，作为参数传入 Function 执行引擎。这构成了变量间的
 *       <em>依赖关系</em>——Function 变量依赖其 inputs 中引用的上游变量，依赖图服务会据此
 *       构建 DAG 进行拓扑排序和自动重算。</li>
 * </ul>
 *
 * 运行时行为（参见 VariableComputationService.computeFunction()）：
 * <ol>
 *   <li>遍历 inputs 列表，对每行提取 parameter 和 variableId</li>
 *   <li>通过 variableId 从 context 中获取源变量的当前值（若尚未计算则递归计算）</li>
 *   <li>以 parameter 为键、变量值为值，构建参数 Map</li>
 *   <li>调用 functionService.execute(functionId, inputs) 执行计算</li>
 * </ol>
 */
public class FunctionConfig extends VariableDefinitionConfig {

  private static final Logger logger = LoggerFactory.getLogger(FunctionConfig.class);

  public static final String KEY_FUNCTION_ID = "functionId";
  public static final String KEY_INPUTS = "inputs";

  @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
  public String functionId;

  @FormField(ordinal = 1, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN,
          desClazz = FunctionInputBindingConfig.class)
  public List<FunctionInputBindingConfig> inputs;

  /** Function 执行引擎在后端，需安全隔离 */
  @Override
  public boolean isBackendComputed() {
    return true;
  }

  /** 两段：所选函数 + 入参绑定列表（折叠为 {@code :形参←源变量} 简写），无绑定行时不输出该段 */
  @Override
  public StringBuffer getConfigDescription() {
    StringBuffer d = new StringBuffer("func:").append(literiaVal(this.functionId));
    if (this.inputs != null && !this.inputs.isEmpty()) {
      d.append(",inputs:").append(FunctionInputBindingConfig.literia(this.inputs));
    }
    return d;
  }

  @TISExtension
  public static class DefaultDescriptor extends BasicDescriptor implements DescriptorUseableShortComment {

    public DefaultDescriptor() {
      super();
      // SELECTABLE 字段必须在 descriptor 上登记候选来源，否则 DescriptorsJSON#getSelectOptions
      // 直接抛异常、整张表单打不开。走 FieldRefConfig 重载（与变量族惯例一致）：急切调用
      // （:: 挂不上该重载）；config 构造期零重逻辑，选项 supplier 仅渲染期求值，函数库
      // 加载失败时 helper 内部降级为空列表，不会阻断表单。
      this.registerSelectOptions(KEY_FUNCTION_ID, WidgetOptionHelper.getOntologyFunctionOptions());

      // functionId 变更 → 整个 inputs 行集按所选函数声明的形参重建（Shape-1：toField 是
      // List 字段本身，没有 "[]" 后缀；render 返回 FunctionInputBindingConfig 元素列表，
      // 序列化为 [{impl, vals}]，前端按 identityValue（= parameter）匹配复用旧行实例，
      // 同名形参上已选的 variableId 不丢）。
      this.valueChangePipe(KEY_FUNCTION_ID, KEY_INPUTS).render((pluginMeta, param) -> {
        try {
          // 1. 没选函数：行集只能是空。不能 return null —— PluginAction 用 Collectors.toMap
          //    汇总，null value 会 NPE。
          // 2. 函数取不到（本体域被删、函数改名等）：降级为空列表而不是抛异常——本方法在表单
          //    渲染期被调用，一个配错的函数名不该让整张表单打不开。
          String functionId = StringUtils.trimToNull(param.getString(KEY_FUNCTION_ID));
          if (functionId == null) {
            return Collections.emptyList();
          }
          OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta(pluginMeta);
          OntologyFunction function = Ontology.loadFunctionDetail(meta.getDomain(), functionId);
          if (!(function instanceof DefaultOntologyFunction defaultFunc)
                  || defaultFunc.getInputParameters() == null) {
            return Collections.emptyList();
          }
          return defaultFunc.getInputParameters().stream()
                  .filter(p -> p != null && StringUtils.isNotEmpty(p.name))
                  .map(p -> {
                    FunctionInputBindingConfig row = new FunctionInputBindingConfig();
                    row.parameter = p.name;
                    return row;
                  }).collect(Collectors.toList());
        } catch (Exception e) {
          logger.warn("load function declared input parameters failed, inputs rows degrade to empty", e);
          return Collections.emptyList();
        }
      });
    }

    @Override
    public String getDisplayName() {
      return "Function";
    }

    @Override
    public String shortComment() {
      return "函数计算";
    }
  }
}
