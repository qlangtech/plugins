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

package com.qlangtech.tis.plugin.ontology.impl.action;

import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementLiteria;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyAction;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ActionType;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType;
import com.qlangtech.tis.plugin.ontology.impl.action.widget.UserInputWidgetType;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import javax.lang.model.SourceVersion;
import java.lang.reflect.Field;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Action 参数池中的一行参数定义，供 {@code MULTI_DESCRIBLE_PLUGIN} 子表单渲染。
 *
 * <p>替代原先 {@link ActionParameters#parameters} 里让用户手写 JSON 数组字符串的做法
 * （违反工程 CLAUDE.md 原则一）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/10/11
 * @see ActionParameters
 * @see com.qlangtech.tis.plugin.ontology.impl.action.rule.PropertyMappingConfig
 */
@SuppressWarnings("all")
public class ActionParameterConfig implements Describable<ActionParameterConfig>,
        IPluginStore.MultiDescribleElement, MultiDescribleElementLiteria {

    static final String KEY_ONTOLOGY_ACTION_PARAMS = "params";
    /**
     * 参数唯一标识。规则里的映射行以该名字引用参数，同时它也是本行的记录键，
     * 并直接用作 Action 扁平表单的字段名（见 {@code ActionFormDescriptorBuilder}）。
     *
     * <p>因此这里用 {@code identity_strict}（不允许连字符）而非 {@code identity}：
     * 连字符不是合法 Java 字段名，会让生成的 groovy 编译失败。唯一性要求仍由
     * 「一行一个键」的表格语义保证。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require, Validator.identity_strict})
    public String parameterId;

    @FormField(ordinal = 1, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String displayName;


    /**
     * 数据类型配置（多态字段）。
     *
     * <p>可选子类：
     * <ul>
     *   <li>{@link PrimitiveDataType} - 基本类型（STRING/INTEGER/DATE 等）
     *   <li>{@link ObjectReferenceDataType} - 对象引用类型
     * </ul>
     *
     * <p>采用多态设计替代原先的枚举 + 条件字段耦合，消除字段间的条件依赖。
     */
    @FormField(ordinal = 3, validate = {Validator.require})
    public ActionParameterDataType dataType;

    @FormField(ordinal = 10, type = FormFieldType.INT_NUMBER, validate = {Validator.require, Validator.integer})
    public Integer order;

    /**
     * Groovy 在 Java 关键字之外额外保留的词，parameterId 撞上这些同样不能作字段名。
     */
    private static final Set<String> GROOVY_RESERVED = Set.of("as", "def", "in", "trait");

    public void generateParamVaildateScript(ValidateScriptBuffer pluginGroovySource) {
        dataType.generateParamVaildateScript(pluginGroovySource, this);
    }

    /**
     * 该参数在生成的 groovy 里用作字段名。
     *
     * <p>{@code parameterId} 已由 {@code identity_strict} 约束成 {@code [A-Z\da-z_]+} 且不以数字开头，
     * 唯一剩余的非法形态是 Java/Groovy 保留字（如 {@code class}、{@code int}、{@code def}），这里兜底拦截。
     */
    public String requireFieldName() {
        if (StringUtils.isBlank(this.parameterId)) {
            throw new IllegalArgumentException("parameterId 不能为空，无法作为表单字段名");
        }
        if (SourceVersion.isKeyword(this.parameterId) || GROOVY_RESERVED.contains(this.parameterId)) {
            throw new IllegalArgumentException(
                    "parameterId '" + this.parameterId + "' 是 Java/Groovy 保留字，不能用作表单字段名");
        }
        return this.parameterId;
    }

    /**
     * 该参数在最终 Action 表单里用什么控件收集；对象引用（{@link ObjectReferenceDataType}）无 widget，
     * MVP 退化为 {@link FormFieldType#INPUTTEXT}，真实对象选择器留作后续。
     */
    public FormFieldType formFieldType() {
        if (dataType instanceof PrimitiveDataType primitive && primitive.widgetType != null) {
            return primitive.widgetType.getFormFieldType();
        }
        return FormFieldType.INPUTTEXT;
    }

    @Override
    public List<UDFDesc> getLiteria() {
        List<UDFDesc> literia = Lists.newArrayList();
        if (StringUtils.isNotEmpty(this.displayName)) {
            literia.add(new UDFDesc("label", this.displayName));
        }
        // 半配置的参数行（多态字段尚未选择）只给 displayName 摘要
        if (this.dataType != null) {
            literia.addAll(this.dataType.getLiteria());
        }
        return literia;
    }

    /**
     * {@link #formFieldType()} → groovy 字段的 Java 类型。
     */
    public String javaType() {
        return switch (formFieldType()) {
            case INT_NUMBER -> "Integer";
            case DECIMAL_NUMBER -> "Double";
            case MULTI_SELECTABLE -> "List<String>";
            case DateTime, DATE -> java.util.Date.class.getName();
            case DURATION_OF_SECOND, DURATION_OF_MINUTE, DURATION_OF_HOUR -> Duration.class.getName();
            case MEMORY_SIZE_OF_BYTE, MEMORY_SIZE_OF_KIBI, MEMORY_SIZE_OF_MEGA -> "Long";
            default -> "String";
        };
    }

    /**
     * 该参数是否必填；对象引用类型无 {@code required} 概念，返回 false。
     */
    public boolean required() {
        return dataType instanceof PrimitiveDataType primitive && Boolean.TRUE.equals(primitive.required);
    }

    /**
     * 参数控件上配置的「内置校验规则」（{@link UserInputWidgetType#presetValidators()}），
     * 由 {@code ActionFormDescriptorBuilder} 拼进生成 groovy 的 {@code @FormField.validate}
     * 注解属性。对象引用类型无 widget，返回空。
     */
    public List<Validator> presetValidators() {
        if (dataType instanceof PrimitiveDataType primitive && primitive.widgetType != null) {
            return primitive.widgetType.presetValidators();
        }
        return Collections.emptyList();
    }

    /**
     * 显示名，缺省退化为 {@link #parameterId}。
     */
    public String label() {
        return StringUtils.defaultIfBlank(this.displayName, this.parameterId);
    }

    /**
     * 帮助文案，仅基本类型（{@link PrimitiveDataType}）有。
     */
    public String help() {
        return dataType instanceof PrimitiveDataType primitive ? primitive.help : null;
    }

//    /**
//     * 默认值：取 widget 的 {@code defaultValue} 并做 Date 归一化，无 widget 或无值返回 null。
//     */
//    public Object dftVal() {
//        if (dataType instanceof PrimitiveDataType primitive && primitive.widgetType != null) {
//            return normalizeDftVal(readPublicField(primitive.widgetType, "defaultValue"));
//        }
//        return null;
//    }

    /**
     * 把本参数的 extra-props 追加到 {@code fieldJson}。
     *
     * <p>{@code label}/{@code help}/{@code dftVal} 这些宿主级属性由本类负责；控件专属属性
     * （如下拉控件的 {@code enum}）委托给 {@code UserInputWidgetType#appendExtraPropsJson} 追加。
     * 这么拆是因为「enum 候选表」只有带 {@code options} 的少数控件才有，不该让每个参数都走一遍探测。
     */
    public JSONObject createExtraPropsJson() {
        JSONObject fieldJson = new JSONObject();
        if (StringUtils.isNotEmpty(label())) {
            fieldJson.put(Option.KEY_LABEL, label());
        }
        if (StringUtils.isNotEmpty(help())) {
            fieldJson.put(Option.KEY_HELP, help());
        }
        // Object defaultVal = dftVal();
//        if (defaultVal != null) {
//            fieldJson.put(com.qlangtech.tis.extension.util.PluginExtraProps.KEY_DFTVAL_PROP, defaultVal);
//        }
        if (dataType instanceof PrimitiveDataType primitive && primitive.widgetType != null) {
            primitive.widgetType.setExtraPropsJson(fieldJson);
        }
        return fieldJson;
    }

    /**
     * 反射读取 widget 上的 public 字段（{@code defaultValue}），不存在返回 null。
     */
    private static Object readPublicField(Object target, String fieldName) {
        try {
            Field field = target.getClass().getField(fieldName);
            return field.get(target);
        } catch (NoSuchFieldException | IllegalAccessException e) {
            return null;
        }
    }

    /**
     * Date 默认值序列化成 ISO 字符串，避免 fastjson 对 Date 的默认形态不定。
     */
    private static Object normalizeDftVal(Object dftVal) {
        if (dftVal instanceof Date date) {
            return DateTimeFormatter.ISO_DATE_TIME.format(date.toInstant().atZone(ZoneOffset.UTC));
        }
        return dftVal;
    }

//    /**
//     * 参数约束配置，决定在表单预览中如何渲染。
//     *
//     * <p>多态字段，可选值：
//     * <ul>
//     *   <li>{@link UserInputConstraint} - 文本输入框</li>
//     *   <li>{@link MultipleChoiceConstraint} - 下拉选项</li>
//     *   <li>{@link DatePickerConstraint} - 日期选择器</li>
//     * </ul>
//     */
//    @FormField(ordinal = 3)
//    public ActionParameterConstraints constraints;

    /**
     * 参数是否在表单中隐藏（用于 Environment variable 场景，如 Current object）。
     */
    @FormField(ordinal = 4, type = FormFieldType.ENUM)
    public Boolean hidden = false;


//    /**
//     * 持久化一行参数配置。
//     *
//     * <p>落盘路径：{@code <cfgRoot>/ontology/<domain>/action-type/params/<parameterId>/<pluginIdVal>.xml}。
//     * 参数名只作为目录名，文件名取自 {@code meta.getPluginIdVal()}（详情页链路里就是 Action 名）——
//     * 这样同一 domain 下不同 Action 的同名参数互不覆盖。调用方必须传入一个
//     * {@code pluginIdVal} 非空的 meta，且读写两条链路共用同一个 meta 实例。
//     *
//     * @param pluginContext 由调用方（httpProcess）显式传入，不要依赖线程上下文
//     */
//    public static void save(IPluginContext pluginContext, OntologyPluginMeta meta, ActionParameterConfig paramConfig) {
//        getOntologyActionTypeParamStore(paramConfig.identityValue(), meta).setPlugins(pluginContext
//                , Optional.empty(), Collections.singletonList(new Descriptor.ParseDescribable(paramConfig)));
//    }


//    /**
//     * @param param 参数名，允许带 {@code .xml} 后缀，这里会剥掉
//     * @see #save(IPluginContext, OntologyPluginMeta, ActionParameterConfig)
//     */
//    public static IPluginStore<?> getOntologyActionTypeParamStore(String param, OntologyPluginMeta pluginMeta) {
//        // 刻意不改写 pluginMeta 的 pluginIdVal：读写链路共用调用方传入的同一个 meta 实例，
//        // 在这里改写会让「文件名」随调用位置而变。
//        IPluginStore<?> paramStore
//                = ACTION_PARAM_STORE_GETTER.getPluginStore(pluginMeta
//                , Optional.of(KEY_ONTOLOGY_ACTION_PARAMS + File.separator + StringUtils.removeEnd(param, XmlFile.KEY_XML_DOT_EXTENSION)));
//        return paramStore;
//    }

    @Override
    public String identityValue() {
        return this.parameterId;
    }


    @TISExtension
    public static class DftDescriptor extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<ActionParameterConfig> {

        @Override
        public String getDisplayName() {
            return "Parameter";
        }

        @Override
        public String shortComment() {
            return "Action 的输入参数";
        }

        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        protected RowDragDropCfg isEnableRowDragDrop() {
            return new RowDragDropCfg(true, "order");
        }

        @Override
        public EnumableSetCfg getEnumableSetCfg() {
            return new EnumableSetCfg(true);
        }

        @Override
        protected List<Pair<Option, IPluginStore.MultiDescribleElement>> getEnumableCandidateSet(ParseDescribable<?> describable) {
            OntologyPluginMeta pluginMeta = OntologyPluginMeta.createPluginMeta();
            OntologyAction action = Ontology.loadActionDetail(pluginMeta.getDomain(), pluginMeta.getPluginIdVal());
            if (!(action instanceof DefaultOntologyAction ontologyAction)) {
                throw new IllegalStateException("action must be type:" + DefaultOntologyAction.class);
            }
            // 参数池由全部规则共同推导：一个 Action 可以组合多条规则（如「创建对象」+「创建链接」），
            // 每条规则各自贡献自己引用的参数。候选按 parameterId 去重 —— 多条规则引用同一个参数
            // （例如同一个对象 RID）时只应出现一行，后出现的规则保留先出现那一行的勾选态。
            //
            // 某条规则还处于半配置状态时（如链接类型未选）其 getEnumableCandidateSet 会主动返回空列表，
            // 因此这里不需要为「坏规则」做额外容错。
            ActionParameters previewInstance = describable.getInstance();
            // 规则可能指向不同的对象类型；多于一个时对象规则的参数名按 <对象类型>_<属性名> 隔离，
            // 否则两个对象类型都有的同名列会在参数池里被 putIfAbsent 合并成一行、执行时互相覆盖
            List<String> objectTypeRefs = ObjectActionType.objectTypeReferences(ontologyAction.getActionTypes());
            return collectCandidates(ontologyAction.getActionTypes(), previewInstance, objectTypeRefs).stream()
                    .map((p)
                            -> Pair.of(p.getLeft(), (IPluginStore.MultiDescribleElement) p.getRight())).toList();
        }

        /**
         * 候选聚合（包级静态以便单测）：按规则顺序收集各规则的参数候选。
         *
         * <p>多对象类型 Action 下两个对象类型的共享属性（如主/副表都有 {@code report_id}）
         * 会各自贡献一行候选——后贡献规则的那行在 Option 展示名上标注「已由 &lt;canonical 参数名&gt; 提供」，
         * 提示用户不必重复勾选：表单字段去重靠 canonical 参数 + 映射行补值
         * （见 {@code ObjectActionType#mergePropertyMappings}）。
         *
         * <p>标注改的是 Option 展示名而非候选实例本身：勾选确认后候选实例会原样持久化，
         * 改 {@code displayName} 会把说明性文字固化进落盘配置。勾选态仍取自已持久化的参数池
         * （存量勾选不被强改），未持久化时默认不勾。
         */
        static List<Pair<Option, ActionParameterConfig>> collectCandidates(List<ActionType> actionTypes,
                                                                           ActionParameters previewInstance,
                                                                           List<String> objectTypeRefs) {
            Map<String, Pair<Option, ActionParameterConfig>> merged = new LinkedHashMap<>();
            Map<String, String> canonicalParams = ObjectActionType.resolveCanonicalParams(
                    actionTypes.stream()
                            .filter((t) -> t instanceof ObjectActionType)
                            .map((t) -> (ObjectActionType) t)
                            .toList(),
                    objectTypeRefs);
            for (ActionType actionType : actionTypes) {
                for (Pair<Option, ActionParameterConfig> candidate
                        : actionType.getEnumableCandidateSet(previewInstance, objectTypeRefs)) {
                    ActionParameterConfig config = candidate.getRight();
                    if (merged.containsKey(config.identityValue())) {
                        // 后出现的规则保留先出现那一行的候选与勾选态（既有 putIfAbsent 语义）
                        continue;
                    }
                    merged.put(config.identityValue(), candidate);
                    // 共享属性标注只适用于带命名空间前缀的对象规则候选：非对象规则的参数、
                    // 单对象类型 Action（canonical 参数名与参数名逐字相同）都不标注
                    if (!(actionType instanceof ObjectActionType objectRule)) {
                        continue;
                    }
                    String prefix = ObjectActionType.namespacePrefix(objectRule.objectTypeReference, objectTypeRefs);
                    if (StringUtils.isEmpty(prefix)
                            || !config.parameterId.startsWith(prefix)
                            || config.parameterId.length() <= prefix.length()) {
                        continue;
                    }
                    String canonical = canonicalParams.get(config.parameterId.substring(prefix.length()));
                    if (canonical != null && !canonical.equals(config.parameterId)) {
                        Option opt = candidate.getLeft();
                        merged.put(config.identityValue(), Pair.of(
                                new Option(opt.getName() + "（已由 " + canonical + " 提供）", opt.getValue())
                                        .setChecked(opt.isChecked()),
                                config));
                    }
                }
            }
            // 各规则只知道自己内部的 0..n 序号，合并后重新按出现顺序排列，
            // 保证运行时表单的字段顺序与参数池表格一致
            int order = 0;
            for (Pair<Option, ActionParameterConfig> candidate : merged.values()) {
                candidate.getRight().order = order++;
            }
            return List.copyOf(merged.values());
        }

        @Override
        public List<ColConfig> colsConfig() {
            // Table 视图要求至少有一列被标记为 clickable，否则 getExtractProps 抛异常
            // （MultiDescribleElementSetSelector.MultiDescribleElementDescriptor#getExtractProps）。
            // 列出的键必须都是本类上真实存在的 @FormField。
            return Lists.newArrayList( //
                    new ColConfig("parameterId", 35).setClickable()
                    // , new ColConfig("order", 5)
                    , ColConfig.literiaDescCol());
        }

        @Override
        public int maxHeight() {
            return 300;
        }
    }
}
