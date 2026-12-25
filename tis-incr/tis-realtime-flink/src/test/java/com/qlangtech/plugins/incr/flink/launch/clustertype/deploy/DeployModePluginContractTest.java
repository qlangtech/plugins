package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugins.incr.flink.launch.clustertype.deploy.DftValHelper;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * DeployMode / AuthMethod 多态插件族契约测试：
 * <ul>
 *     <li>子类 .json 存在性规则：带 {@code @FormField} 的子类必须有同名 .json（缺失则 label/help
 *     全空且不报错），零字段子类必须没有；抽象基类不建 json</li>
 *     <li>json 键覆盖：.json 必须覆盖子类全部 @FormField 字段</li>
 *     <li>getter 默认值兜底（物化完整子树约定：XStream 不走字段初值）</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class DeployModePluginContractTest {

    private static final String RES_DIR = "src/main/resources/com/qlangtech/plugins/incr/flink/launch/clustertype/deploy";

    @Test
    public void formResourceExistenceFollowsFormFields() throws Exception {
        // 零字段子类：必须没有 json
        assertNoFormField(LocalDeployMode.class);
        assertFalse(new File(RES_DIR, "LocalDeployMode.json").exists());

        // 抽象基类：不建 json
        assertFalse(new File(RES_DIR, "DeployMode.json").exists());
        assertFalse(new File(RES_DIR, "AuthMethod.json").exists());

        // 带字段子类：必须有 json 且覆盖全部 @FormField 字段
        assertJsonCoversAllFormFields(RemoteDeployMode.class, "host", "sshUser", "sshPort", "authMethod");
        assertJsonCoversAllFormFields(PasswordAuthMethod.class, "sshPassword");
        assertJsonCoversAllFormFields(PrivateKeyAuthMethod.class, "sshPrivateKeyPath", "hostKeyFingerprint");
    }

    /**
     * 反射断言类内 @FormField 字段清单与预期一致（防止新增字段漏登记到本测试）
     */
    private void assertNoFormField(Class<?> clazz) {
        assertTrue(clazz.getName() + " expect zero @FormField fields"
                , formFieldNames(clazz).isEmpty());
    }

    private void assertJsonCoversAllFormFields(Class<?> clazz, String... expectFields) throws Exception {
        List<String> actualFields = formFieldNames(clazz);
        assertEquals(clazz.getSimpleName() + " @FormField fields", expectFields, actualFields.toArray());

        File jsonFile = new File(RES_DIR, clazz.getSimpleName() + ".json");
        assertTrue("missing form resource json:" + jsonFile.getAbsolutePath(), jsonFile.exists());
        JSONObject json = JSONObject.parseObject(new String(
                Files.readAllBytes(jsonFile.toPath()), StandardCharsets.UTF_8));
        for (String fieldName : expectFields) {
            assertTrue("json:" + jsonFile.getName() + " missing entry for field:" + fieldName
                    , json.containsKey(fieldName));
        }
    }

    private List<String> formFieldNames(Class<?> clazz) {
        List<String> result = new ArrayList<>();
        for (Field f : clazz.getDeclaredFields()) {
            if (f.getAnnotation(FormField.class) != null) {
                result.add(f.getName());
            }
        }
        return result;
    }

    // ===================================================================
    //  getter 默认值兜底
    // ===================================================================

    @Test
    public void remoteDeployModeGetterFallbacks() {
        RemoteDeployMode remote = new RemoteDeployMode();
        assertEquals(22, remote.getSshPort());
        assertEquals(System.getProperty("user.name"), remote.getSshUser());
        // host 无 json dftVal（目标主机须显式填写），getter 兜底返本机地址
        assertEquals(com.qlangtech.tis.realtime.utils.NetUtils.getHost(), remote.getHost());

        remote.host = "10.15.2.33";
        remote.sshPort = 2222;
        remote.sshUser = "deploy";
        assertEquals("10.15.2.33", remote.getHost());
        assertEquals(2222, remote.getSshPort());
        assertEquals("deploy", remote.getSshUser());
    }

    @Test
    public void privateKeyPathFallbackAndTildeExpansion() {
        PrivateKeyAuthMethod key = new PrivateKeyAuthMethod();
        // null 兜底默认 ~/.ssh/id_rsa（展开为绝对路径）
        String expectDefault = System.getProperty("user.home") + "/.ssh/id_rsa";
        assertEquals(expectDefault, key.getResolvedPrivateKeyPath());

        // 用户手填 ~ 形态 → 展开 user.home
        key.sshPrivateKeyPath = "~/.ssh/id_ed25519";
        assertEquals(expectDefault.replace("id_rsa", "id_ed25519"), key.getResolvedPrivateKeyPath());

        // 绝对路径原样返回
        key.sshPrivateKeyPath = "/opt/keys/deploy_rsa";
        assertEquals("/opt/keys/deploy_rsa", key.getResolvedPrivateKeyPath());
    }

    @Test
    public void dftValHelperMatchesGetterFallback() {
        // json dftVal Groovy 供给与运行时兜底必须一致，避免表单预填与实际执行值漂移
        assertEquals(DftValHelper.sshUser(), System.getProperty("user.name"));
        assertEquals(DftValHelper.privateKeyPath(), System.getProperty("user.home") + "/.ssh/id_rsa");
    }

    // ===================================================================
    //  REST 端口可达性探测（secondVerify 的可单测部分；BLOCKED 分支需真实防火墙环境，不模拟）
    // ===================================================================

    @Test
    public void probeRestPortDistinguishesOpenAndRefused() throws Exception {
        // OPEN：本地起一个监听 socket
        try (java.net.ServerSocket server = new java.net.ServerSocket(0)) {
            assertEquals(RemoteDeployMode.ProbeResult.OPEN
                    , RemoteDeployMode.probeRestPort("127.0.0.1", server.getLocalPort()));
        }
        // REFUSED：取空闲端口后立即释放（无监听）→ 连接被明确拒绝=网络路径通畅
        int freePort;
        try (java.net.ServerSocket server = new java.net.ServerSocket(0)) {
            freePort = server.getLocalPort();
        }
        assertEquals(RemoteDeployMode.ProbeResult.REFUSED
                , RemoteDeployMode.probeRestPort("127.0.0.1", freePort));
    }
}
