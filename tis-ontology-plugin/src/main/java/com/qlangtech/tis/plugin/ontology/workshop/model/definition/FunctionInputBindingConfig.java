package com.qlangtech.tis.plugin.ontology.workshop.model.definition;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyFunction;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.function.DefaultOntologyFunction;
import com.qlangtech.tis.plugin.ontology.impl.function.FunctionInputParameter;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * {@link FunctionConfig#inputs} 中的一行「函数形参 ← 源变量」绑定，供
 * {@code MULTI_DESCRIBLE_PLUGIN} 子表单渲染。
 *
 * <p>行集<b>由宿主的 {@code functionId} 级联派生</b>（Shape-1 整表重建）：宿主 descriptor
 * 声明 {@code valueChangePipe("functionId", "inputs")}，render 把所选函数声明的形参
 * （{@code FunctionImplementation#inputParameters}）逐个映射成一行；前端按
 * {@link #identityValue()}（即 {@link #parameter}）匹配复用旧行实例，因此换选函数时
 * 同名形参上已选的变量绑定不会丢。enumerable set（见
 * {@link DftDescriptor#getEnumableSetCfg()}）保证手动添加也只能从函数声明的形参里勾选
 * —— {@code parameter} 结构上不可能出现形参之外的值。
 *
 * <p>不沿用 {@link FunctionParamConfig}：那个类的 {@code parameter} 服务于
 * {@code SQLQueryConfig#parameters} 的 SQL 占位符语义（自由文本是合法的），而本类的
 * {@code parameter} 必须是函数已声明的形参名——两处的约束不同，且共享 descriptor 的
 * {@code registerSelectOptions} 会把 SQL 参数的下拉候选污染成空列表。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @see FunctionConfig
 */
public class FunctionInputBindingConfig
        implements Describable<FunctionInputBindingConfig>, IPluginStore.MultiDescribleElement {

    public static final String KEY_PARAMETER = "parameter";
    public static final String KEY_VARIABLE_ID = "variableId";

    /**
     * 函数声明的输入参数名，同时是本行的记录键（identity）。
     *
     * <p>值域由宿主 {@code FunctionConfig} 的 {@code functionId} 级联约束（整表重建 +
     * enumerable 勾选候选），所以这里敢用 {@link Validator#identity} 严格格式——能进来的
     * 值必然来自 {@code FunctionInputParameter#name}（本身即 {@code identity_strict} 校验过的
     * {@code ^[a-zA-Z][a-zA-Z0-9_]*$}）。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT,
            validate = {Validator.require, Validator.identity})
    public String parameter;

    /**
     * 提供该参数取值的当前 Workshop 模块变量名。
     *
     * <p>候选 = 当前 module 全部变量（{@code WidgetOptionHelper#getWorkshopVariableOptions}，
     * 在本类 descriptor 上静态注册，与 functionId 无关、无需级联）。刻意<b>不</b>加
     * {@code Validator.require}：函数形参可以先落行、后补绑定（「未绑定」是合法中间态）。
     */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {})
    public String variableId;

    @Override
    public String identityValue() {
        return this.parameter;
    }

    /**
     * 绑定行列表 → 精简单行摘要：每行折叠为 {@code :形参←源变量}，行间逗号分隔；
     * {@code null} / 空列表返回空串。「未绑定」是合法中间态（{@link #variableId} 无
     * {@code require} 校验），此时只折叠成 {@code :形参←}。
     *
     * <p>与 {@link FunctionParamConfig#literia(List)} 同格式但<b>不共用</b>：两者
     * {@code parameter} 的语义约束不同（SQL 自由占位符 vs 函数声明形参，见类注释），
     * 静态助手各放各的元素类。
     */
    public static String literia(List<FunctionInputBindingConfig> rows) {
        if (rows == null || rows.isEmpty()) {
            return StringUtils.EMPTY;
        }
        return rows.stream()
                .filter(r -> r != null && StringUtils.isNotEmpty(r.parameter))
                .map(r -> ":" + r.parameter + "←" + StringUtils.trimToEmpty(r.variableId))
                .collect(Collectors.joining(","));
    }

    @TISExtension
    public static class DftDescriptor
            extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<FunctionInputBindingConfig> {

        public DftDescriptor() {
            super();
            // 模块变量候选是静态集合：supplier 仅在 getSelectOptions（表单元数据下发）时求值，
            // 构造期零重逻辑；无插件上下文的裸构造（如单测 new DftDescriptor()）不会触发加载，
            // 求值失败时 helper 内部宽 catch 降级为空列表。
            this.registerSelectOptions(KEY_VARIABLE_ID, WidgetOptionHelper::getWorkshopVariableOptions);
        }

        @Override
        public String getDisplayName() {
            return "InputBinding";
        }

        @Override
        public String shortComment() {
            return "参数变量绑定";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            // Table 视图要求至少一列 clickable（getExtractProps 强制校验），否则用户无法打开行编辑面板。
            return Lists.newArrayList(//
                    new ColConfig(KEY_PARAMETER, 40).setClickable()//
                    , new ColConfig(KEY_VARIABLE_ID, 40));
        }

        @Override
        public int maxHeight() {
            return 300;
        }

        @Override
        public EnumableSetCfg getEnumableSetCfg() {
            // depth 0 = 候选依赖「当前字段的直接宿主」，即 FunctionConfig 本身；
            // 它的 functionId 已由宿主 pipe（toField 恰为 "inputs"）收进 httpProcess 的
            // 相关字段白名单，这里 getInstance() 能直接读到。
            return new EnumableSetCfg(true, 0);
        }

        @Override
        protected List<Pair<Option, IPluginStore.MultiDescribleElement>> getEnumableCandidateSet(
                ParseDescribable<?> describable) {
            try {
                if (!(describable.getInstance() instanceof FunctionConfig host)) {
                    return Collections.emptyList();
                }
                String functionId = StringUtils.trimToNull(host.functionId);
                if (functionId == null) {
                    // 还没选函数：候选只能是空，「设置」对话框里不勾任何行
                    return Collections.emptyList();
                }
                OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta();
                OntologyFunction function = Ontology.loadFunctionDetail(meta.getDomain(), functionId);
                if (!(function instanceof DefaultOntologyFunction defaultFunc)
                        || defaultFunc.getInputParameters() == null) {
                    return Collections.emptyList();
                }
                Set<String> selected = (host.inputs == null) ? Collections.emptySet()
                        : host.inputs.stream()
                        .map(FunctionInputBindingConfig::identityValue)
                        .filter(StringUtils::isNotEmpty)
                        .collect(Collectors.toSet());

                List<Pair<Option, IPluginStore.MultiDescribleElement>> candidates = Lists.newArrayList();
                for (FunctionInputParameter param : defaultFunc.getInputParameters()) {
                    if (param == null || StringUtils.isEmpty(param.name)) {
                        continue;
                    }
                    // Option.value 必须与 identityValue() 逐字一致：generate_target_instance
                    // 按勾选的 Option.value 回查元素 identity，错一个字符就是静默加不进列表
                    candidates.add(Pair.of(new Option(param.name, param.name).setChecked(selected.contains(param.name)),
                            newInstance(param.name)));
                }
                return candidates;
            } catch (Throwable t) {
                // 渲染期降级：一个取不到的函数名不能让整张表单打不开
                return Collections.emptyList();
            }
        }

        private static FunctionInputBindingConfig newInstance(String parameter) {
            FunctionInputBindingConfig row = new FunctionInputBindingConfig();
            row.parameter = parameter;
            return row;
        }
    }
}
