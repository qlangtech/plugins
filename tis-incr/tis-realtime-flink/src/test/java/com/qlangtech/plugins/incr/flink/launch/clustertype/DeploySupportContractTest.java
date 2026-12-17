package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.plugin.annotation.FormField;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link Standalone#deploySupport} 候选族（FlinkDeploySupport off/on）契约测试：
 * 子类 .json 存在性规则、displayName（dftVal 逐字匹配依据）、引用解析
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class DeploySupportContractTest {

    private static final String RES_DIR = "src/main/resources/com/qlangtech/plugins/incr/flink/launch/clustertype";

    @Test
    public void offSubclassHasZeroFormFieldAndNoJson() {
        for (Field f : DeploySupportOff.class.getDeclaredFields()) {
            assertFalse("DeploySupportOff expect zero @FormField fields, found:" + f.getName()
                    , f.getAnnotation(FormField.class) != null);
        }
        assertFalse(new File(RES_DIR, "DeploySupportOff.json").exists());
        assertEquals("off", new DeploySupportOff.DftDesc().getDisplayName());
        assertEquals("off", new DeploySupportOff().identityValue());
    }

    @Test
    public void onSubclassHasAutoDeployRefFieldAndJson() throws Exception {
        List<String> formFields = new ArrayList<>();
        for (Field f : DeploySupportOn.class.getDeclaredFields()) {
            if (f.getAnnotation(FormField.class) != null) {
                formFields.add(f.getName());
            }
        }
        assertEquals(1, formFields.size());
        assertEquals(DeploySupportOn.KEY_AUTO_DEPLOY_REF, formFields.get(0));

        File json = new File(RES_DIR, "DeploySupportOn.json");
        assertTrue("missing form resource json:" + json.getAbsolutePath(), json.exists());
        JSONObject jsonContent = JSONObject.parseObject(
                new String(Files.readAllBytes(json.toPath()), StandardCharsets.UTF_8));
        assertTrue(jsonContent.containsKey(DeploySupportOn.KEY_AUTO_DEPLOY_REF));

        assertEquals("on", new DeploySupportOn.DftDesc().getDisplayName());
        assertEquals("on", new DeploySupportOn().identityValue());
        // 抽象基类不建 json
        assertFalse(new File(RES_DIR, "FlinkDeploySupport.json").exists());
    }

    @Test
    public void resolveRefThrowsWhenStoreEmpty() {
        DeploySupportOn on = new DeploySupportOn();
        // 引用为空
        try {
            on.getDeploySupportCfg();
            throw new AssertionError("expect IllegalStateException for empty ref");
        } catch (IllegalStateException expect) {
            // expected
        }
        // store 中无匹配实例（测试环境 plugin store 为空）
        on.autoDeployRef = "not-exist-deploy-support";
        try {
            on.getDeploySupportCfg();
            throw new AssertionError("expect IllegalStateException for unmatched ref");
        } catch (IllegalStateException expect) {
            assertTrue(expect.getMessage().contains("not-exist-deploy-support"));
        }
    }

    @Test
    public void standaloneDeploySupportDefaultsToOff() throws Exception {
        Standalone standalone = new Standalone();
        assertTrue("deploySupport 字段初值应为 DeploySupportOff"
                , standalone.deploySupport instanceof DeploySupportOff);

        // XStream 不走构造器/字段初值：模拟旧 XML 反序列化得 null → readResolve 兜底为 off
        standalone.deploySupport = null;
        assertNull(standalone.deploySupport);
        java.lang.reflect.Method resolve = Standalone.class.getDeclaredMethod("readResolve");
        resolve.setAccessible(true);
        resolve.invoke(standalone);
        assertTrue(standalone.deploySupport instanceof DeploySupportOff);

        // off 的 startProcess 永不执行
        try {
            new DeploySupportOff().startProcess(null, null, null);
            throw new AssertionError("expect UnsupportedOperationException");
        } catch (UnsupportedOperationException expect) {
            // expected
        }
    }
}
