package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.qlangtech.plugins.incr.flink.common.FlinkCluster;
import com.qlangtech.tis.extension.AIAssistSupport;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.plugin.annotation.FormField;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * deploySupport 候选族契约测试：off 子类存在性规则 + {@link Standalone#descFilter} 过滤逻辑
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class DeploySupportOffTest {

    private static final String RES_DIR = "src/main/resources/com/qlangtech/plugins/incr/flink/launch/clustertype";

    @Test
    public void offSubclassHasZeroFormFieldAndNoJson() {
        for (Field f : DeploySupportOff.class.getDeclaredFields()) {
            assertFalse("DeploySupportOff expect zero @FormField fields, found:" + f.getName()
                    , f.getAnnotation(FormField.class) != null);
        }
        assertFalse(new File(RES_DIR, "DeploySupportOff.json").exists());
    }

    @Test
    public void offDisplayNameIsSwitchOff() {
        assertEquals("off", new DeploySupportOff.DftDesc().getDisplayName());
        assertEquals("off", new DeploySupportOff().identityValue());
    }

    @Test
    public void descFilterKeepsAIAssistFamilyOnly() {
        // 家族成员：off 子类与部署支持插件都必须保留
        Descriptor<DeploySupportOff> offDesc = new Descriptor<DeploySupportOff>(DeploySupportOff.class) {
        };
        Descriptor<StandaloneFlinkDeployingAIAssistSupport> deployDesc
                = new Descriptor<StandaloneFlinkDeployingAIAssistSupport>(StandaloneFlinkDeployingAIAssistSupport.class) {
        };
        // 家族外：FlinkCluster 等普通 ParamsConfig 候选必须剔除
        Descriptor<FlinkCluster> clusterDesc = new Descriptor<FlinkCluster>(FlinkCluster.class) {
        };

        List<Descriptor> candidates = new ArrayList<>();
        candidates.add(offDesc);
        candidates.add(deployDesc);
        candidates.add(clusterDesc);

        List<? extends Descriptor> filtered = Standalone.descFilter(candidates);
        assertEquals(2, filtered.size());
        assertTrue(filtered.contains(offDesc));
        assertTrue(filtered.contains(deployDesc));
        assertFalse(filtered.contains(clusterDesc));
    }

    @Test
    public void standaloneDeploySupportDefaultsToOff() throws Exception {
        Standalone standalone = new Standalone();
        assertTrue("deploySupport 字段初值应为 DeploySupportOff"
                , standalone.deploySupport instanceof DeploySupportOff);

        // XStream 不走构造器/字段初值：模拟旧 XML 反序列化得 null → readResolve 兜底为 off
        standalone.deploySupport = null;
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

    @Test
    public void deploySupportOffIsAIAssistFamily() {
        assertTrue(AIAssistSupport.class.isAssignableFrom(DeploySupportOff.class));
        assertTrue(AIAssistSupport.class.isAssignableFrom(StandaloneFlinkDeployingAIAssistSupport.class));
        // 家族外 sanity
        assertFalse(AIAssistSupport.class.isAssignableFrom(FlinkCluster.class));
    }
}
