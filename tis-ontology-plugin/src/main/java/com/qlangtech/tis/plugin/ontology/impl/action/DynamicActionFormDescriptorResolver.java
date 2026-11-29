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

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.IDynamicDescriptorResolver;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.util.GroovyFormDescriptorCompiler;
import com.qlangtech.tis.plugin.ontology.Ontology;
import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.io.FilenameFilter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * 运行时表单（{@code ActionFormDescriptorBuilder} 落盘的 {@code form/<actionName>.groovy|.json}）
 * 的动态 Descriptor 解析器。
 *
 * <p>生成类不在 Sezpoz 扩展索引里，{@code TIS.get().getDescriptor(impl)} 按扩展索引遍历永远
 * 查不到 —— 本 resolver 作为 {@link IDynamicDescriptorResolver} 扩展点实现被兜底询问：
 * 按 impl（{@code com.qlangtech.tis.plugin.ontology.impl.<domain>.action.<ClassName>}）解析出
 * domain，扫描该 domain 的 {@code form/} 目录，对每个 {@code .groovy} 源码做文本匹配
 * （{@code package} 行 + 类名边界），命中后编译 + 回灌字段描述 JSON。
 *
 * <p>刻意不做 PascalCase→snake_case 的文件名反推：Action 名受 {@code Validator.identity}
 * 约束，允许连字符与数字开头（{@code resolveClassName} 会补 {@code Action} 前缀），反推不可靠；
 * 源码文本匹配是唯一可靠的坐标还原方式。
 *
 * <p>结果按 groovy 源码内容 SHA-256 缓存：参数池改动会重写 {@code .groovy}，哈希变化自动失效；
 * 同结构重复请求 O(1)。每次 resolve 都重读文件算哈希 —— 文件只有几 KB，代价可忽略。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/27
 * @see ActionFormDescriptorBuilder#writeToDisk
 * @see ActionFormDescriptorBuilder#loadFromDisk
 */
@TISExtension
@SuppressWarnings("all")
public class DynamicActionFormDescriptorResolver implements IDynamicDescriptorResolver {

    /**
     * 生成类包名前缀（与 {@code ActionFormDescriptorBuilder#PKG_NAMESPACE_PREFIX} 同源），
     * impl 形态：{@code 前缀 + <domain> + ".action." + <ClassName>}。
     */
    private static final String IMPL_PKG_PREFIX = "com.qlangtech.tis.plugin.ontology.impl.";

    /**
     * descriptor 缓存：key = groovy 源码 SHA-256，源码变化自动失效。
     */
    private static final Cache<String, Descriptor> DESCRIPTOR_CACHE = CacheBuilder.newBuilder()
            .maximumSize(256)
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .build();

    @Override
    public Descriptor resolve(String impl) {
        if (StringUtils.isEmpty(impl) || !impl.startsWith(IMPL_PKG_PREFIX)) {
            return null;
        }
        // 形态校验：前缀 + <domain> + ".action." + <ClassName>，四段缺一不可
        String rest = impl.substring(IMPL_PKG_PREFIX.length());
        int actionSeg = rest.indexOf(".action.");
        if (actionSeg <= 0 || actionSeg == rest.length() - ".action.".length()) {
            return null;
        }
        String domain = rest.substring(0, actionSeg);
        if (domain.contains(".")) {
            // domain 段不允许再带包分段（resolvePackageName 生成的一段式包名）
            return null;
        }
        String className = rest.substring(actionSeg + ".action.".length());
        if (className.contains(".")) {
            return null;
        }
        return resolveFormDescriptor(domain, impl, className);
    }

    /**
     * 扫描 domain 的 form/ 目录按源码文本匹配还原 descriptor；未命中任何文件返回 null，
     * 让 TIS 继续原有 requireNonNull 报错路径（错误信息保持可诊断）。
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Descriptor resolveFormDescriptor(String domain, String impl, String className) {
        File formDir;
        try {
            formDir = Ontology.OntologyEnum.Action.storeKeyGetter
                    .getAssistRootDir(domain, Optional.of(ActionFormDescriptorBuilder.KEY_FORM_SUB_DIR));
        } catch (Exception e) {
            // domain 目录体系尚未建立（如 assist root 依赖的其他目录不存在），视为无落盘表单
            return null;
        }
        if (formDir == null || !formDir.isDirectory()) {
            return null;
        }
        final String expectedPkg = ActionFormDescriptorBuilder.resolvePackageName(domain);
        File[] groovyFiles = formDir.listFiles((FilenameFilter) (dir, name) -> name.endsWith(".groovy"));
        if (groovyFiles == null) {
            return null;
        }
        for (File groovyFile : groovyFiles) {
            try {
                String groovySource = Files.readString(groovyFile.toPath(), StandardCharsets.UTF_8);
                if (!matchSource(groovySource, expectedPkg, className)) {
                    continue;
                }
                String jsonPath = groovyFile.getAbsolutePath();
                jsonPath = jsonPath.substring(0, jsonPath.length() - ".groovy".length()) + ".json";
                String extraPropsJson = Files.exists(new File(jsonPath).toPath())
                        ? Files.readString(new File(jsonPath).toPath(), StandardCharsets.UTF_8) : "{}";
                return compileCached(groovySource, impl, extraPropsJson);
            } catch (IllegalStateException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException("can not resolve dynamic action form descriptor:" + impl, e);
            }
        }
        return null;
    }

    /**
     * 源码文本匹配：{@code package} 行逐字相等 + 类名按词边界出现（防 {@code FooActionForm}
     * 误命中 {@code FooActionFormBar}）。
     */
    static boolean matchSource(String groovySource, String expectedPkg, String className) {
        if (groovySource == null) {
            return false;
        }
        for (String line : groovySource.split("\n")) {
            String trimmed = line.trim();
            if (trimmed.startsWith("package")) {
                if (!trimmed.equals("package " + expectedPkg)) {
                    return false;
                }
                break;
            }
        }
        // 类名词边界匹配（\b 在字母/数字间不成立，FooActionFormBar 中的 FooActionForm 不会被命中）
        return java.util.regex.Pattern.compile("\\bclass\\s+" + java.util.regex.Pattern.quote(className) + "\\b")
                .matcher(groovySource).find();
    }

    /**
     * 编译 + 注入，按 groovy 源码哈希缓存。
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Descriptor compileCached(String groovySource, String impl, String extraPropsJson) {
        String hash = sha256(groovySource + '\n' + extraPropsJson);
        Descriptor cached = DESCRIPTOR_CACHE.getIfPresent(hash);
        if (cached != null) {
            return cached;
        }
        Descriptor<?> descriptor = GroovyFormDescriptorCompiler.compile(impl, groovySource);
        GroovyFormDescriptorCompiler.injectExtraProps(descriptor, extraPropsJson);
        DESCRIPTOR_CACHE.put(hash, descriptor);
        return descriptor;
    }

    private static String sha256(String input) {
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
}
