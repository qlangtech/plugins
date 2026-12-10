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
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.util.GroovyFormDescriptorCompiler;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.util.DefaultDescriptorsJSON;
import com.qlangtech.tis.util.DescriptorsMeta;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * 把「参数池」动态编译成一个扁平的运行时表单 Descriptor，供 Action Type 详情页右侧的
 * 「表单预览」实时渲染，并在用户保存后落盘成 groovy + json 两个文件，作为执行期的稳定渲染源。
 *
 * <p>为什么必须走 groovy 代码生成：{@link com.qlangtech.tis.extension.impl.PropertyType}
 * 构造器强制要求真实 {@link java.lang.reflect.Field}（且字段必须是 public 非 static），
 * 纯 Java 运行时拼不出可序列化的 PropertyType；groovy 是现成的生成器。
 *
 * <p>生成类的包名 / 类名按 domain + actionName 参数化（见 {@link #resolveFormClassName}），
 * 每个 Action 一类，避免不同 Action 的运行时表单 impl 相互撞车。
 *
 * <p>三个使用场景（同一套「参数池 → 字段元数据 → groovy 源码 + 注入 extra-props」推导）：
 * <ol>
 *   <li><b>预览</b>{@link #build}：内存编译不落盘，结果按内容哈希缓存，同结构重复请求 O(1)。
 *       只服务「参数池尚未落盘」的 live 编辑链路（resolveActionForm / executeActionInPreview）；</li>
 *   <li><b>保存</b>{@link #writeToDisk}：把 groovy 源码与描述 JSON 写到 {@code form/}；</li>
 *   <li><b>执行/回放</b>{@link #loadFromDisk} / {@link #loadDescriptorFromDisk}：读两个文件编译 +
 *       注入，不再解析 ActionParameters。落盘态链路（resolveRuntimeForm / getActionRelevant /
 *       executeAction）统一走此入口，编译结果按内容哈希缓存。</li>
 * </ol>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/10/16
 */
public final class ActionFormDescriptorBuilder {

    /**
     * form/ 子目录名，与 params/ 平行落在 {@code <cfgRoot>/ontology/<domain>/action-type/} 下。
     */
    public static final String KEY_FORM_SUB_DIR = "form";

    /**
     * 生成 groovy 类的包名三段式：{@code com.qlangtech.tis.plugin.ontology.impl.<domain>.action}。
     */
    private static final String PKG_NAMESPACE_PREFIX = "com.qlangtech.tis.plugin.ontology.impl.";
    private static final String PKG_ACTION_SEGMENT = "action";

    /**
     * 生成类名后缀：类名 = PascalCase(actionName) + {@code ActionForm}。
     */
    private static final String CLASS_NAME_SUFFIX = "ActionForm";
    private static final String DESC_CLASS_NAME = "Desc";

    /**
     * 预览结果的 content-hash 缓存：只有参数「结构」变化时才重新编译。
     */
    private static final Cache<String, DescriptorsMeta> PREVIEW_CACHE = CacheBuilder.newBuilder()
            .maximumSize(256)
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .build();

    /**
     * 磁盘产物（{@code form/<actionName>.groovy|.json}）编译结果的 content-hash 缓存，
     * {@link #loadDescriptorFromDisk} 与 {@link DynamicActionFormDescriptorResolver} 兜底还原共用：
     * key = groovy 源码 + 描述 JSON 的 SHA-256，文件内容变化哈希即变、缓存自动失效。
     * （原 resolver 本地缓存收敛至此，同一份产物全进程只编译一次。）
     */
    private static final Cache<String, Descriptor> DISK_DESCRIPTOR_CACHE = CacheBuilder.newBuilder()
            .maximumSize(256)
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .build();

    private ActionFormDescriptorBuilder() {
    }

    // ---------------------------------------------------------------------
    // 对外入口
    // ---------------------------------------------------------------------

    /**
     * 预览入口：把参数池推导成扁平表单 Descriptor 并序列化回 {@link DescriptorsMeta}。
     *
     * <p>结果按内容哈希缓存。注意缓存复用同一个 {@link DescriptorsMeta} 实例：它只被
     * fastjson 序列化回传、从不回写，复用是安全的。
     */
    public static DescriptorsMeta build(OntologyPluginMeta paramMeta, ActionParameters params) {
        String hash = contentHash(paramMeta, params);
        DescriptorsMeta cached = PREVIEW_CACHE.getIfPresent(hash);
        if (cached != null) {
            return cached;
        }
        BuildResult result = buildUncached(paramMeta, params);
        PREVIEW_CACHE.put(hash, result.meta);
        return result.meta;
    }

    /**
     * 执行入口：用当前 Action 已持久化的参数池现场生成运行时 Descriptor。
     *
     * <p>生成类不在 Sezpoz 扩展索引里，{@code TIS.get().getDescriptor(impl)} 永远查不到，
     * 因此这里把 descriptor 实例直接返回给调用方（{@code AttrValMap} 支持显式传入）。
     */
    public static Descriptor<?> buildDescriptor(OntologyPluginMeta paramMeta, ActionParameters params) {
        return buildUncached(paramMeta, params).descriptor;
    }

    /**
     * 保存入口：把 groovy 源码与描述 JSON 落盘到
     * {@code <cfgRoot>/ontology/<domain>/action-type/form/<actionName>.groovy|.json}。
     *
     * <p>actionName 取 {@code paramMeta.getPluginIdVal()}（调用方保存前已回填，见
     * {@code ActionParameters#save}），与生成类名共用同一推导，杜绝「文件名与类名错位」。
     *
     * <p>执行期（{@link #loadFromDisk}）读这两个文件即可还原 Descriptor，不再解析参数池。
     */
    public static void writeToDisk(OntologyPluginMeta paramMeta, ActionParameters params) throws Exception {
        BuildResult result = buildUncached(paramMeta, params);
        String actionName = paramMeta.getPluginIdVal();
        java.io.File formDir = Ontology.OntologyEnum.Action.storeKeyGetter
                .getAssistRootDir(paramMeta.getDomain(), Optional.of(KEY_FORM_SUB_DIR));
        if (!formDir.exists() && !formDir.mkdirs()) {
            throw new IllegalStateException("can not create dir:" + formDir.getAbsolutePath());
        }
        Files.writeString(new java.io.File(formDir, actionName + ".groovy").toPath(),
                result.groovySource, StandardCharsets.UTF_8);
        Files.writeString(new java.io.File(formDir, actionName + ".json").toPath(),
                result.extraPropsJson, StandardCharsets.UTF_8);
    }

    /**
     * 执行入口：读回落盘的 groovy + json，编译并注入 extra-props，返回 Descriptor 序列化结果。
     */
    public static DescriptorsMeta loadFromDisk(String domain, String actionName) throws Exception {
        return serialize(loadDescriptorFromDisk(domain, actionName));
    }

    /**
     * 执行入口：读回落盘的 groovy + json，编译并注入 extra-props，返回运行时 Descriptor。
     *
     * <p>编译结果按内容哈希缓存（{@link #DISK_DESCRIPTOR_CACHE}）：每次调用仍重读文件算哈希
     * （文件只有几 KB，代价可忽略），但只有产物内容变化才会重新编译。
     *
     * <p>产物缺失（如落盘机制上线前保存的存量 Action）直接抛错，不做现场推导兜底 ——
     * 强一致：落盘产物是执行期的稳定渲染源，回退重推导会让 render 与 execute 语义漂移；
     * 提示重新保存 Action 以生成表单产物。
     */
    public static Descriptor<?> loadDescriptorFromDisk(String domain, String actionName) throws Exception {
        java.io.File formDir = Ontology.OntologyEnum.Action.storeKeyGetter
                .getAssistRootDir(domain, Optional.of(KEY_FORM_SUB_DIR));
        Path groovyPath = new java.io.File(formDir, actionName + ".groovy").toPath();
        Path jsonPath = new java.io.File(formDir, actionName + ".json").toPath();
        if (!Files.exists(groovyPath)) {
            throw new IllegalStateException("groovy source not found:" + groovyPath
                    + "，请重新保存该 Action 以生成表单产物");
        }
        String groovySource = Files.readString(groovyPath, StandardCharsets.UTF_8);
        String extraPropsJson = Files.exists(jsonPath)
                ? Files.readString(jsonPath, StandardCharsets.UTF_8) : "{}";

        GroovyClassRef classRef = GroovyClassRef.of(domain, actionName);
        return compileCached(classRef.pkg() + "." + classRef.className(), groovySource, extraPropsJson);
    }

    /**
     * 编译 + 注入，按 groovy 源码 + 描述 JSON 的内容哈希缓存（{@link #DISK_DESCRIPTOR_CACHE}）。
     * 磁盘读回（{@link #loadDescriptorFromDisk}）与 resolver 兜底还原共用同一缓存槽位，
     * 同一份产物全进程只编译一次。
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    static Descriptor<?> compileCached(String impl, String groovySource, String extraPropsJson) {
        String hash = sha256(groovySource + '\n' + extraPropsJson);
        Descriptor cached = DISK_DESCRIPTOR_CACHE.getIfPresent(hash);
        if (cached != null) {
            return cached;
        }
        Descriptor<?> descriptor = GroovyFormDescriptorCompiler.compile(impl, groovySource);
        injectExtraProps(descriptor, extraPropsJson);
        DISK_DESCRIPTOR_CACHE.put(hash, descriptor);
        return descriptor;
    }

    // ---------------------------------------------------------------------
    // 核心推导
    // ---------------------------------------------------------------------

    /**
     * 一次「参数池 → groovy 源码 + 描述 JSON + Descriptor」的完整推导。
     */
    private static BuildResult buildUncached(OntologyPluginMeta paramMeta, ActionParameters params) {
        List<ActionParameterConfig> parameters = nonNullParameters(params);
        GroovyClassRef classRef = GroovyClassRef.of(paramMeta);
        String groovySource = generateGroovySource(paramMeta, classRef, parameters);
        String extraPropsJson = generateExtraPropsJson(parameters);

        Descriptor<?> descriptor = compileDescriptor(classRef, groovySource);
        // descriptor.getPropertyTypes(false);
        injectExtraProps(descriptor, extraPropsJson);
        DescriptorsMeta meta = serialize(descriptor);
        return new BuildResult(groovySource, extraPropsJson, meta, descriptor);
    }

    /**
     * 过滤掉参数池里可能的 null 行（部分表单态下会出现），源码与描述 JSON 共用同一份有效参数。
     */
    private static List<ActionParameterConfig> nonNullParameters(ActionParameters params) {
        return params.getParameters().stream().filter(Objects::nonNull).toList();
    }

    /**
     * 生成 groovy 源码。字段名直接取 parameterId（已由 identity_strict 约束为合法标识符），
     * 显示名由注入的 label 承载；包名与类名由 {@code classRef}（domain + actionName）决定。
     */
    private static String generateGroovySource(OntologyPluginMeta paramMeta, GroovyClassRef classRef,
                                               List<ActionParameterConfig> parameters) {
        if (CollectionUtils.isEmpty(parameters)) {
            throw new IllegalArgumentException("parameters can not be be empty");
        }
        StringBuilder sb = new StringBuilder(512);
        sb.append("package ").append(classRef.pkg()).append("\n\n");
        sb.append("import com.qlangtech.tis.extension.Describable\n");
        sb.append("import com.qlangtech.tis.extension.Descriptor\n");
        sb.append("import com.qlangtech.tis.plugin.annotation.FormField\n");
        sb.append("import com.qlangtech.tis.plugin.annotation.FormFieldType\n");
        sb.append("import com.qlangtech.tis.plugin.annotation.Validator\n");
        // 校验方法（validateXxx）签名所需的两类：4 参精确类型见 Descriptor#createValidateMap
        sb.append("import com.alibaba.citrus.turbine.Context\n");
        sb.append("import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler\n");
        sb.append("import java.util.List\n");
        sb.append("import java.util.Map\n\n");
        sb.append("class ").append(classRef.className()).append(" implements Describable<")
                .append(classRef.className()).append("> {\n\n");


        for (ActionParameterConfig param : parameters) {
            final int ordinal = Objects.requireNonNull(param.order, "order can not be null");
            sb.append("    @FormField(ordinal = ").append(ordinal)
                    .append(", type = FormFieldType.").append(param.formFieldType().name())
                    .append(", validate = ").append(validateAnnotationVal(param))
                    .append(")\n");
            sb.append("    public ").append(param.javaType()).append(" ").append(param.requireFieldName()).append("\n\n");

        }

        // 生成类不在 Sezpoz 扩展索引里，TIS.getDescriptor(Class) 查不到；执行链路上若有
        // plugin.getDescriptor() 调用会拿到 null，这里返回自带的 Desc 兜底。
        sb.append("    @Override\n");
        sb.append("    Descriptor getDescriptor() {\n");
        sb.append("        return new Desc()\n");
        sb.append("    }\n\n");

        sb.append("    static class ").append(DESC_CLASS_NAME).append(" extends Descriptor<")
                .append(classRef.className()).append("> {\n\n");
        sb.append("        String getDisplayName() {\n");
        sb.append("            return 'Action_Form_Preview'\n");
        sb.append("        }\n\n");
        // descriptor 级 extractProps（与 injectExtraProps 注入的「按字段」extra-props 是两套机制），
        // 序列化进 descriptor.extractProps，供前端读取。

        /**
         * 生成各 param 的校验逻辑：控件往同一个 buffer 里追加 validateXxx 方法
         * （签名注册契约见 {@code Descriptor#createValidateMap}），indent=8 与
         * Desc 类成员在下方 sb 里的 8 空格缩进对齐。
         */
        ValidateScriptBuffer blockScript = new ValidateScriptBuffer();
        for (ActionParameterConfig paramCfg : parameters) {
            paramCfg.generateParamVaildateScript(blockScript);
        }
        sb.append(blockScript.getContent());

        sb.append("        @Override\n");
        sb.append("        public Map<String, Object> getExtractProps(boolean forAIPromote) {\n");
        sb.append("            Map<String, Object> props = super.getExtractProps(forAIPromote);\n");
        // 注意别写成 OntologyDomain.ONTOLOGY_DOMAIN：那是 HeteroEnum 实例不是字符串，
        // 拼进 groovy 会得到 "…OntologyDomain$1@…" —— 双引号里的 $1 还会被当成 GString 插值，直接编译失败。
        // 值用单引号包裹，domain/actionName 即使含 $ 也不会被插值。
        sb.append("            props.put(\"" + OntologyDomain.NAME_ONTOLOGY_DOMAIN + "\", '" + paramMeta.getDomain() + "');\n");
        sb.append("            props.put(\"" + OntologyDomain.FIELD_ONTOLOGY_ACTION_NAME + "\", '" + paramMeta.getPluginIdVal() + "');\n");
        sb.append("            return props;\n");
        sb.append("        }\n");
        sb.append("    }\n");
        sb.append("}\n");
        return sb.toString();
    }

    /**
     * 拼字段 {@code @FormField} 注解的 {@code validate} 属性：
     * {@code required} 语义的 {@code Validator.require} 恒排首位，参数控件上配置的
     * 「内置校验规则」（{@link ActionParameterConfig#presetValidators()}）按勾选序追加、
     * 按枚举身份去重。生成形态如 {@code [Validator.require, Validator.email]}。
     *
     * <p>执行入口是内核 {@code PropertyType#getValidator}——它合并注解 validate 属性，
     * 因此内置规则<b>不生成任何校验脚本</b>（自定义正则才走 {@code generateParamVaildateScript}）。
     */
    private static String validateAnnotationVal(ActionParameterConfig param) {
        List<Validator> validates = Lists.newArrayList();
        if (param.required()) {
            validates.add(Validator.require);
        }
        for (Validator v : param.presetValidators()) {
            if (!validates.contains(v)) {
                validates.add(v);
            }
        }
        if (validates.isEmpty()) {
            return "[]";
        }
        return validates.stream().map((v) -> "Validator." + v.name())
                .collect(Collectors.joining(", ", "[", "]"));
    }

    /**
     * 描述 JSON：字段名 → 该字段的 extra-props（label/help/dftVal/enum…）。
     * 每个字段写哪些 key 由 {@link ActionParameterConfig#createExtraPropsJson} 决定，
     * 这里只做逐字段聚合；落盘后由 {@link #injectExtraProps} 回灌。
     */
    private static String generateExtraPropsJson(List<ActionParameterConfig> parameters) {
        JSONObject root = new JSONObject();
        for (ActionParameterConfig param : parameters) {
            JSONObject fieldJson = param.createExtraPropsJson();
            root.put(param.requireFieldName(), fieldJson);
        }
        return root.toJSONString();
    }

    /**
     * 编译 groovy 源码并反射取出嵌套的 {@code Desc} descriptor 实例。
     * 实现已下沉到核心层 {@link GroovyFormDescriptorCompiler}（resolver 还原动态表单时共用同一套）。
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private static Descriptor<?> compileDescriptor(GroovyClassRef classRef, String groovySource) {
        return GroovyFormDescriptorCompiler.compile(classRef.pkg() + "." + classRef.className(), groovySource);
    }

    /**
     * 把描述 JSON 回灌进 {@code fieldExtraDescs}，从而合并进最终序列化结果。
     * 实现已下沉到核心层 {@link GroovyFormDescriptorCompiler}（resolver 还原动态表单时共用同一套）。
     */
    private static void injectExtraProps(Descriptor<?> descriptor, String extraPropsJson) {
        GroovyFormDescriptorCompiler.injectExtraProps(descriptor, extraPropsJson);
    }

    /**
     * 序列化 descriptor 为前端消费的 {@link DescriptorsMeta}。
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private static DescriptorsMeta serialize(Descriptor<?> descriptor) {
        return new DefaultDescriptorsJSON(descriptor).getDescriptorsJSON();
    }

    // ---------------------------------------------------------------------
    // 工具
    // ---------------------------------------------------------------------

    /**
     * 生成 groovy 类的包名：{@code com.qlangtech.tis.plugin.ontology.impl.<domain>.action}。
     *
     * <p>domain 名受 {@code Validator.identity_strict}（{@code [A-Z\da-z_]+}）约束，唯一非法
     * 形态是数字开头（Java 包名段不允许），这里补 {@code _} 前缀兜底。
     */
    public static String resolvePackageName(String domain) {
        if (StringUtils.isEmpty(domain)) {
            throw new IllegalArgumentException("domain can not be empty");
        }
        String segment = Character.isDigit(domain.charAt(0)) ? "_" + domain : domain;
        return PKG_NAMESPACE_PREFIX + segment + "." + PKG_ACTION_SEGMENT;
    }

    /**
     * 生成 groovy 类名：actionName 按下划线 / 连字符逐段首字母大写拼成 PascalCase，
     * 再追加 {@code ActionForm} 后缀。例如 {@code chartxy_daily_report_create} →
     * {@code ChartxyDailyReportCreateActionForm}。
     *
     * <p>Action 名只受 {@code Validator.identity}（{@code [A-Z\da-z_\-]+}）约束，
     * 连字符与数字开头都是合法形态 —— 前者按分隔符切分清洗，后者补 {@code Action} 前缀，
     * 保证产物恒为合法 Java 类名。同域内 Action 名已由重名校验按 ignoreCase 查重，
     * 这里不再处理 PascalCase 归并后的理论撞名。
     */
    public static String resolveClassName(String actionName) {
        if (StringUtils.isEmpty(actionName)) {
            throw new IllegalArgumentException("actionName can not be empty");
        }
        StringBuilder pascal = new StringBuilder(actionName.length());
        for (String segment : actionName.split("[^A-Za-z0-9]+")) {
            if (segment.isEmpty()) {
                continue;
            }
            pascal.append(Character.toUpperCase(segment.charAt(0))).append(segment, 1, segment.length());
        }
        if (pascal.length() == 0) {
            throw new IllegalArgumentException("can not derive class name from actionName:" + actionName);
        }
        if (Character.isDigit(pascal.charAt(0))) {
            pascal.insert(0, "Action");
        }
        return pascal.append(CLASS_NAME_SUFFIX).toString();
    }

    /**
     * 生成 groovy 类的完整路径（即运行时表单插件 impl），如
     * {@code com.qlangtech.tis.plugin.ontology.impl.order.action.ChartxyDailyReportCreateActionForm}。
     */
    public static String resolveFormClassName(String domain, String actionName) {
        return resolvePackageName(domain) + "." + resolveClassName(actionName);
    }

    /**
     * 内容哈希：groovy 源码 + 描述 JSON 的 SHA-256，是预览缓存的 key。
     */
    private static String contentHash(OntologyPluginMeta paramMeta, ActionParameters params) {
        // 哈希只需 groovy 源码 + 描述 JSON，不必真编译；但复用推导能保证 key 与产物严格一致。
        List<ActionParameterConfig> parameters = nonNullParameters(params);
        String src = generateGroovySource(paramMeta, GroovyClassRef.of(paramMeta), parameters);
        String json = generateExtraPropsJson(parameters);
        return sha256(src + '\n' + json);
    }

    static String sha256(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                hex.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
            }
            return hex.toString();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * 一次推导的中间产物：groovy 源码、描述 JSON、序列化结果、运行时 descriptor。
     */
    private record BuildResult(String groovySource, String extraPropsJson, DescriptorsMeta meta,
                               Descriptor<?> descriptor) {
    }

    /**
     * 生成 groovy 类的坐标（包名 + 类名）。
     *
     * <p>类名按 Action 参数化：每个 Action 一类，impl（{@code Descriptor#getId()} 即本坐标
     * 的 FQCN）全局唯一，避免不同 Action 的运行时表单提交 impl 相互撞车。同一 Action 反复
     * 重编译仍是同名类，{@code setClassCacheEntry} 覆盖同一缓存槽位，不累积。
     *
     * <p>生成、编译、落盘、回读四处必须共用同一推导，这里收敛两个工厂防错位。
     */
    private record GroovyClassRef(String pkg, String className) {

        static GroovyClassRef of(OntologyPluginMeta paramMeta) {
            return of(paramMeta.getDomain(), paramMeta.getPluginIdVal());
        }

        static GroovyClassRef of(String domain, String actionName) {
            return new GroovyClassRef(resolvePackageName(domain), resolveClassName(actionName));
        }
    }
}
