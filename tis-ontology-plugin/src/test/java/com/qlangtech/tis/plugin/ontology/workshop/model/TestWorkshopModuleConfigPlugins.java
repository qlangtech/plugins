package com.qlangtech.tis.plugin.ontology.workshop.model;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.plugin.ontology.workshop.TisPluginFormTestSupport;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * {@code WorkshopModule} 两个「开关型」模块级配置改造的回归测试。
 *
 * <p>本轮把 {@code autoRefreshConfig} / {@code routingConfig} 从
 * 「单类 + {@code Boolean enabled}」改成「抽象基类 + 开启子类 + 关闭子类」——
 * 开关由 <b>Java 类型</b>承担（范式与 {@code TestWorkshopConfigPlugins} 钉住的
 * Variable 家族一致，但改造落在 {@code model} 包，扫描前缀不同，故另立一类）。
 *
 * <p>钉住三条没有任何编译期保护的接线：
 *
 * <ol>
 *   <li><b>子类形态</b> —— 每个基类恰好两个具体子类，其中恰好一个的
 *       {@code getDisplayName()} 返回 {@link Descriptor#SWITCH_OFF}</li>
 *   <li><b>默认项接线</b> —— {@code WorkshopModule.json} 两个字段的 {@code dftVal}
 *       必须是 {@code "off"}（前端拿 {@code dftVal} 逐项比对子类 displayName 选默认项）</li>
 *   <li><b>存量兼容</b> —— 「开启」子类保留的 legacy {@code enabled} 字段在
 *       {@code false} 时必须经 {@code readResolve()} 归一成 Off 子类，
 *       {@code true} / null 时保持自身；新实例默认 {@code true}（round-trip 稳定）</li>
 * </ol>
 *
 * <p>与 {@code TestWorkshopConfigPlugins} 同路数：不依赖 TIS 运行期，
 * 默认 surefire 配置即可运行。
 */
public class TestWorkshopModuleConfigPlugins {

    /** 本轮改造所在的包 */
    private static final String MODEL_PKG = "com.qlangtech.tis.plugin.ontology.workshop.model.";

    private static final String FIELD_AUTO_REFRESH = "autoRefreshConfig";
    private static final String FIELD_ROUTING = "routingConfig";

    /** 基类 -> 期望的「开启」子类；「关闭」子类由 displayName == SWITCH_OFF 识别 */
    private static final Map<Class<?>, Class<?>> BASES = new LinkedHashMap<>();

    static {
        BASES.put(ModuleRoutingConfig.class, RoutingConfig.class);
        BASES.put(ModuleAutoRefreshConfig.class, AutoRefreshConfig.class);
    }

    /** legacy enabled 字段名（两个开启子类同名） */
    private static final String LEGACY_ENABLED_FIELD = "enabled";

    /** 前端工程根目录（CLAUDE.md：所有前端代码在 tis-console） */
    private static final Path FRONTEND_ROOT = Paths.get("../../tis-console");

    // ===================================================================
    // 1. 子类形态
    // ===================================================================

    /**
     * 每个基类的具体子类集合必须双向相等：「开启子类 + 一个 displayName == off 的关闭子类」。
     * 加子类必须同时更新本测试与前端。
     */
    @Test
    public void everyBaseHasExactlyTwoSubclassesOneOfWhichIsOff() {
        for (Map.Entry<Class<?>, Class<?>> e : BASES.entrySet()) {
            Class<?> base = e.getKey();
            Set<Class<?>> actual = TisPluginFormTestSupport.concreteSubclassesOf(base, MODEL_PKG);

            Set<String> expected = new TreeSet<>(Arrays.asList(
                    e.getValue().getSimpleName(),
                    TisPluginFormTestSupport.offSubclassOf(base, MODEL_PKG).getSimpleName()));
            Assert.assertEquals(base.getSimpleName() + " 应恰好有两个具体子类（一个开启、一个关闭），"
                            + "实际：" + TisPluginFormTestSupport.names(actual),
                    expected, TisPluginFormTestSupport.names(actual));

            List<String> offs = new ArrayList<>();
            for (Class<?> sub : actual) {
                if (Descriptor.SWITCH_OFF.equals(TisPluginFormTestSupport.descriptorOf(sub).getDisplayName())) {
                    offs.add(sub.getSimpleName());
                }
            }
            Assert.assertEquals(base.getSimpleName() + " 应恰好有一个子类的 displayName 是 "
                    + "SWITCH_OFF（前端按它选默认项），实际是：" + offs, 1, offs.size());
        }
    }

    /**
     * descriptor 的 {@code clazz} 必须落在具体子类上，两个子类的 {@code getId()}
     * 不得撞成同一个（否则前端在 impl 下拉里分辨不出开关）。
     */
    @Test
    public void descriptorsIdentifyTheirConcreteSubclass() {
        for (Class<?> onSubclass : BASES.values()) {
            Descriptor<?> desc = TisPluginFormTestSupport.descriptorOf(onSubclass);
            Assert.assertEquals(onSubclass.getSimpleName() + " 的 descriptor.getId() 应等于其自身 FQCN",
                    onSubclass.getName(), desc.getId());
        }
    }

    // ===================================================================
    // 2. 默认项接线（跨语言约定）
    // ===================================================================

    /**
     * {@code WorkshopModule.json} 里两个开关字段的 {@code dftVal} 必须逐字等于
     * {@code "off"} —— 前端拿它比对子类 displayName 选默认项，写错的表现是
     * 「新建模块默认落到了某个开启子类上」，一行日志都没有。
     */
    @Test
    public void switchFieldsDefaultToOffInFormResource() {
        JSONObject resource = TisPluginFormTestSupport.formResource(
                "com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule");
        Assert.assertNotNull("WorkshopModule.json 应存在", resource);

        for (String fieldName : new String[]{FIELD_AUTO_REFRESH, FIELD_ROUTING}) {
            JSONObject fieldMeta = resource.getJSONObject(fieldName);
            Assert.assertNotNull(fieldName + " 在 WorkshopModule.json 里应有条目", fieldMeta);
            Assert.assertEquals(fieldName + " 的默认项应为开关的关闭态（dftVal 必须逐字等于 "
                            + "Descriptor.SWITCH_OFF，前端按它匹配子类的 displayName）",
                    Descriptor.SWITCH_OFF, fieldMeta.getString("dftVal"));
        }
    }

    /**
     * 跨语言哨兵：前端 {@code module.model.ts} 的 {@code WorkshopModule} 接口如果开始
     * 消费这两个配置的扁平形态（如 {@code autoRefreshConfig.enabled}），这里就是提醒
     * 改造者「字段已变多态，读侧需要按 {@code impl/vals} 摊包」。当前该读点是死的
     * （服务端 {@code toResultJSON} 从不下发这两个键），故只在前端出现
     * {@code .enabled} 读取时给出提示性失败。
     */
    @Test
    public void frontendDoesNotReadLegacyFlatEnabled() throws Exception {
        Path moduleState = FRONTEND_ROOT.resolve("src/workshop/services/module-state.service.ts");
        org.junit.Assume.assumeTrue("前端工程不在场，跳过", Files.isRegularFile(moduleState));
        String text = Files.readString(moduleState);
        Assert.assertTrue("前端 module-state.service.ts 仍在读 module.autoRefreshConfig?.enabled —— "
                        + "改造后 enabled 已不是表单字段（开关由 impl 类型承担），"
                        + "该读点需要按多态形态重接",
                !text.contains("autoRefreshConfig?.enabled"));
    }

    // ===================================================================
    // 3. 存量兼容（readResolve 归一）
    // ===================================================================

    /**
     * legacy {@code enabled} 的归一语义：
     * <ul>
     *   <li>{@code true}（存量开启态 / 新实例默认）→ 保持自身实例</li>
     *   <li>{@code false}（存量关闭态）→ 替换成对应 Off 子类实例</li>
     *   <li>{@code null}（字段被手工剔除的极端 XML）→ 保持自身（以 impl FQCN 为准）</li>
     * </ul>
     * 这条坏了的表现是存量「关闭」模块在加载后静默翻成「开启」，故逐一钉住。
     */
    @Test
    public void legacyEnabledFieldResolvesToOffSubclass() throws Exception {
        resolveCase(RoutingConfig.class, RoutingConfigOff.class, true, false);
        resolveCase(RoutingConfig.class, RoutingConfigOff.class, false, true);
        resolveCase(AutoRefreshConfig.class, AutoRefreshConfigOff.class, true, false);
        resolveCase(AutoRefreshConfig.class, AutoRefreshConfigOff.class, false, true);
    }

    /**
     * 新实例（未触碰 legacy 字段）round-trip 后必须保持「开启」语义 ——
     * 若默认值被改回 {@code false}，下一次保存会把启用态配置写成关闭态。
     */
    @Test
    public void freshOnInstanceDefaultsToLegacyTrue() throws Exception {
        for (Class<?> onSubclass : BASES.values()) {
            Object fresh = onSubclass.getDeclaredConstructor().newInstance();
            Field enabled = onSubclass.getDeclaredField(LEGACY_ENABLED_FIELD);
            enabled.setAccessible(true);
            Assert.assertEquals(onSubclass.getSimpleName() + " 的新实例 legacy enabled 应为 true"
                            + "（否则保存后再加载会被 readResolve 翻成关闭态）",
                    Boolean.TRUE, enabled.get(fresh));
        }
    }

    private static void resolveCase(Class<?> onSubclass, Class<?> offSubclass,
                                    boolean enabledVal, boolean expectOff) throws Exception {
        Object instance = onSubclass.getDeclaredConstructor().newInstance();
        Field enabled = onSubclass.getDeclaredField(LEGACY_ENABLED_FIELD);
        enabled.setAccessible(true);
        enabled.set(instance, enabledVal);

        Method readResolve = onSubclass.getDeclaredMethod("readResolve");
        readResolve.setAccessible(true);
        Object resolved = readResolve.invoke(instance);

        if (expectOff) {
            Assert.assertEquals(onSubclass.getSimpleName() + " 在 legacy enabled=" + enabledVal
                    + " 时应归一成 " + offSubclass.getSimpleName(), offSubclass, resolved.getClass());
        } else {
            Assert.assertSame(onSubclass.getSimpleName() + " 在 legacy enabled=" + enabledVal
                    + " 时应保持自身", instance, resolved);
        }
    }
}
