package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.LocalDeployMode;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.LocalExecChannel;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.RemoteDeployMode;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.realtime.utils.NetUtils;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.lang3.StringUtils;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;

import java.io.File;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2025/12/8
 */
public class StandaloneFlinkDeployingAIAssistSupportTest {

    @Rule
    public TemporaryFolder tmpFolder = new TemporaryFolder();

    @Test
    public void testStartProcess() throws Exception {
        StandaloneFlinkDeployingAIAssistSupport assistSupport = new StandaloneFlinkDeployingAIAssistSupport();
        assistSupport.port = 8081;
        assistSupport.slot = 1;
        assistSupport.tmMemory = com.qlangtech.tis.plugin.MemorySize.ofMebiBytes(1728);
        assistSupport.flinkDeployDir = "/opt/misc";
        assistSupport.dataDir = "/opt/data/tis";
        IPluginContext pluginContext = IPluginContext.namedContext("xxx");
        Context ctx = new DefaultContext();

        assistSupport.startProcess(IAgentContext.createNull(), pluginContext, ctx);
    }

    /**
     * deployMode 默认为 LocalDeployMode（Java 字段初值；XStream 旧数据缺元素由 readResolve 兜底）
     */
    @Test
    public void testDeployModeDefault() {
        StandaloneFlinkDeployingAIAssistSupport assistSupport = new StandaloneFlinkDeployingAIAssistSupport();
        assertTrue(assistSupport.deployMode instanceof LocalDeployMode);
        assertTrue(assistSupport.getDeployMode() instanceof LocalDeployMode);
        // 本机（mac/linux 非docker）环境支持
        assertTrue(assistSupport.environmentSupport());
    }

    /**
     * 部署目标主机地址多态取值：local=TIS 本机地址（对齐原顶层 host 字段 dftVal）；
     * remote=子表单显式配置值，未配置时兜底返本机地址
     */
    @Test
    public void testGetHostPolymorphic() {
        StandaloneFlinkDeployingAIAssistSupport assistSupport = new StandaloneFlinkDeployingAIAssistSupport();
        // local 模式：无用户可配 host，取本机地址
        assertEquals(NetUtils.getHost(), assistSupport.getHost());
        assertEquals(NetUtils.getHost(), new LocalDeployMode().getHost());

        // remote 模式：显式配置的 host 优先
        RemoteDeployMode remote = new RemoteDeployMode();
        remote.host = "10.15.2.33";
        assertEquals("10.15.2.33", remote.getHost());

        // remote 模式：未配置（存量实例/XStream 不走字段初值）兜底返本机地址
        assertEquals(NetUtils.getHost(), new RemoteDeployMode().getHost());
    }

    @Test
    public void testJoinPath() {
        assertEquals("/opt/misc/flink-tis-1.20.1"
                , StandaloneFlinkDeployingAIAssistSupport.joinPath("/opt/misc", "flink-tis-1.20.1"));
        assertEquals("/opt/misc/flink-tis-1.20.1"
                , StandaloneFlinkDeployingAIAssistSupport.joinPath("/opt/misc/", "flink-tis-1.20.1"));
    }

    /**
     * config.yaml 修改逻辑幂等：重复 apply 结果一致
     */
    @Test
    public void testApplyFlinkConfigModificationIdempotent() {
        StandaloneFlinkDeployingAIAssistSupport assistSupport = new StandaloneFlinkDeployingAIAssistSupport();
        assistSupport.slot = 2;
        assistSupport.tmMemory = com.qlangtech.tis.plugin.MemorySize.ofMebiBytes(1728);
        assistSupport.dataDir = "/opt/data/tis";
        assistSupport.port = 8082;

        Yaml yaml = new Yaml();
        // 模拟 Flink 1.20 config.yaml 真实结构：扁平点号键 + env.java.opts.all 嵌套
        String initialYaml = "taskmanager.numberOfTaskSlots: 1\n" +
                "taskmanager.memory.process.size: 1728m\n" +
                "rest.port: 8081\n" +
                "env:\n" +
                "  java:\n" +
                "    opts:\n" +
                "      all: -XX:+UseG1GC -Ddata.dir=/old/dir -DnotFetchFromCenterRepository=true\n";
        Map<String, Object> config = yaml.load(new StringReader(initialYaml));

        assistSupport.applyFlinkConfigModification(config);

        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        options.setPrettyFlow(true);
        Yaml yamlWriter = new Yaml(options);
        StringWriter firstWriter = new StringWriter();
        yamlWriter.dump(config, firstWriter);

        // 第二轮：重新 load → apply → dump
        Map<String, Object> config2 = yaml.load(new StringReader(firstWriter.toString()));
        assistSupport.applyFlinkConfigModification(config2);
        StringWriter secondWriter = new StringWriter();
        yamlWriter.dump(config2, secondWriter);

        assertEquals("expect idempotent modification", firstWriter.toString(), secondWriter.toString());

        // 校验修改后的关键配置
        assertEquals(2, config2.get("taskmanager.numberOfTaskSlots"));
        assertEquals((1728 * 2) + "m", config2.get("taskmanager.memory.process.size"));
        assertEquals(8082, config2.get("rest.port"));
        Map<String, Object> envOpts = (Map<String, Object>) ((Map<String, Object>) config2.get("env")).get("java");
        Map<String, Object> optsMap = (Map<String, Object>) envOpts.get("opts");
        String allOpts = (String) optsMap.get("all");
        // 旧 data.dir 被清掉、新值唯一出现
        assertTrue(allOpts.contains("-Ddata.dir=/opt/data/tis"));
        assertEquals(1, StringUtils.countMatches(allOpts, "-Ddata.dir="));
        assertEquals(1, StringUtils.countMatches(allOpts, "-DnotFetchFromCenterRepository=true"));
    }

    /**
     * remote 模式不追加 offline 标记（首次任务提交须走中心仓库在线同步 per-app tpi），
     * 且无条件清除逻辑会把已部署集群 config.yaml 中的残留离线标记擦掉（幂等）
     */
    @Test
    public void testApplyFlinkConfigModificationRemoteModeStripStaleOfflineFlag() {
        StandaloneFlinkDeployingAIAssistSupport assistSupport = new StandaloneFlinkDeployingAIAssistSupport();
        assistSupport.deployMode = new RemoteDeployMode();
        assistSupport.slot = 2;
        assistSupport.tmMemory = com.qlangtech.tis.plugin.MemorySize.ofMebiBytes(1728);
        assistSupport.dataDir = "/opt/data/tis";
        assistSupport.port = 8082;

        Yaml yaml = new Yaml();
        // 模拟存量 remote 集群：config.yaml 已被旧版部署逻辑写入离线标记
        String initialYaml = "taskmanager.numberOfTaskSlots: 1\n" +
                "taskmanager.memory.process.size: 1728m\n" +
                "rest.port: 8081\n" +
                "env:\n" +
                "  java:\n" +
                "    opts:\n" +
                "      all: -XX:+UseG1GC -Ddata.dir=/old/dir -DnotFetchFromCenterRepository=true\n";
        Map<String, Object> config = yaml.load(new StringReader(initialYaml));

        assistSupport.applyFlinkConfigModification(config);

        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        Yaml yamlWriter = new Yaml(options);
        StringWriter firstWriter = new StringWriter();
        yamlWriter.dump(config, firstWriter);

        // 残留离线标记被清除、不再追加
        Map<String, Object> config1 = yaml.load(new StringReader(firstWriter.toString()));
        String allOpts1 = (String) ((Map<String, Object>) ((Map<String, Object>) ((Map<String, Object>) config1
                .get("env")).get("java")).get("opts")).get("all");
        assertFalse("remote mode shall strip stale offline flag", allOpts1.contains("-DnotFetchFromCenterRepository"));
        assertTrue(allOpts1.contains("-Ddata.dir=/opt/data/tis"));
        assertEquals(1, StringUtils.countMatches(allOpts1, "-Ddata.dir="));

        // 幂等：二次 apply 结果一致
        Map<String, Object> config2 = yaml.load(new StringReader(firstWriter.toString()));
        assistSupport.applyFlinkConfigModification(config2);
        StringWriter secondWriter = new StringWriter();
        yamlWriter.dump(config2, secondWriter);
        assertEquals("expect idempotent modification", firstWriter.toString(), secondWriter.toString());
    }

    /**
     * offline 部署（local 模式）dataDir 的 libs/plugins 必须已含 .tpi 插件，部署期直接拦截；
     * online 部署（remote 模式）首次任务提交自动同步，空目录放行
     */
    @Test
    public void testValidateDataDirOfflineRequireTpiReady() throws IOException {
        File dataDir = tmpFolder.newFolder("tis-data");
        File pluginsDir = new File(dataDir, "libs/plugins");
        assertTrue(pluginsDir.mkdirs());

        StandaloneFlinkDeployingAIAssistSupport assistSupport = new StandaloneFlinkDeployingAIAssistSupport();
        assistSupport.slot = 1;
        assistSupport.tmMemory = com.qlangtech.tis.plugin.MemorySize.ofMebiBytes(1728);
        assistSupport.dataDir = dataDir.getAbsolutePath();
        assistSupport.port = 8083;

        // local 模式（默认 deployMode）+ 空插件目录 → 拦截
        try (LocalExecChannel channel = new LocalExecChannel()) {
            try {
                assistSupport.validateDataDir(channel);
                fail("local offline mode with empty plugins dir shall be rejected");
            } catch (IllegalStateException e) {
                assertTrue(e.getMessage().contains("offline deploy mode requires tpi plugins ready"));
            }

            // 放入 dummy tpi 后通过
            Files.write(new File(pluginsDir, "tis-datax-hudi-plugin.tpi").toPath()
                    , "dummy".getBytes(StandardCharsets.UTF_8));
            assistSupport.validateDataDir(channel);
        }

        // remote 模式 + 空插件目录 → 放行（在线运行，首次任务提交自动同步）
        File remoteDataDir = tmpFolder.newFolder("tis-data-remote");
        StandaloneFlinkDeployingAIAssistSupport remoteSupport = new StandaloneFlinkDeployingAIAssistSupport();
        remoteSupport.deployMode = new RemoteDeployMode();
        remoteSupport.slot = 1;
        remoteSupport.tmMemory = com.qlangtech.tis.plugin.MemorySize.ofMebiBytes(1728);
        remoteSupport.dataDir = remoteDataDir.getAbsolutePath();
        remoteSupport.port = 8083;
        try (LocalExecChannel channel = new LocalExecChannel()) {
            remoteSupport.validateDataDir(channel);
        }
    }

    /**
     * ls -1 输出解析：.tpi 后缀命中
     */
    @Test
    public void testContainsTpiFile() {
        assertFalse(StandaloneFlinkDeployingAIAssistSupport.containsTpiFile(null));
        assertFalse(StandaloneFlinkDeployingAIAssistSupport.containsTpiFile(""));
        assertFalse(StandaloneFlinkDeployingAIAssistSupport.containsTpiFile("flink\nREADME.txt\n"));
        assertTrue(StandaloneFlinkDeployingAIAssistSupport.containsTpiFile("tis-datax-hudi-plugin.tpi\nother.jar"));
    }
}
