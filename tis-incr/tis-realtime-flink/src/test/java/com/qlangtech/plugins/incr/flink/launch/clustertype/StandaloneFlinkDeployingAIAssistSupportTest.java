package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.LocalDeployMode;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.lang3.StringUtils;
import org.junit.Test;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;

import java.io.StringReader;
import java.io.StringWriter;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2025/12/8
 */
public class StandaloneFlinkDeployingAIAssistSupportTest {
    @Test
    public void testStartProcess() throws Exception {
        StandaloneFlinkDeployingAIAssistSupport assistSupport = new StandaloneFlinkDeployingAIAssistSupport();
        assistSupport.host = com.qlangtech.tis.realtime.utils.NetUtils.getHost();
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
}
