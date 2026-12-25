package com.qlangtech.plugins.incr.flink.launch.clustertype;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.plugins.incr.flink.common.FlinkCluster;
import com.qlangtech.plugins.incr.flink.launch.FlinkPropAssist;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.DeployExecChannel;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.DeployMode;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.ExecResult;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.LocalDeployMode;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.RemoteDeployMode;
import com.qlangtech.plugins.incr.flink.launch.clustertype.deploy.SshExecChannel;
import com.qlangtech.tis.aiagent.core.IAgentContext;
import com.qlangtech.tis.aiagent.llm.LLMProvider;
import com.qlangtech.tis.config.flink.IFlinkCluster;
import com.qlangtech.tis.extension.AIAssistSupport;
import com.qlangtech.tis.extension.PluginManager;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.lang.PayloadLink;
import com.qlangtech.tis.manage.common.CenterResource;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;
import com.qlangtech.tis.util.DescribableJSON;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.impl.AttrVals;
import com.qlangtech.tis.util.impl.PluginEqualResult;
import org.apache.commons.compress.utils.Lists;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.SystemUtils;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;

import static com.qlangtech.plugins.incr.flink.common.FlinkCluster.FLINK_DEFAULT_RETRY_MAX_ATTEMPTS;
import static com.qlangtech.tis.manage.common.Config.KEY_TIS_PLUGIN_ROOT;
import static com.qlangtech.tis.manage.common.Config.SUB_DIR_LIBS;

/**
 * TIS 初次安装 本地环境中还没有部署 Flink Standalone环境，如果用户还没有安装的话，需要Agent将Standalone环境部署完毕。
 *
 * <p>通过 {@link #deployMode} 支持两种部署策略，部署编排逻辑共用一套（{@link DeployExecChannel} 执行通道抽象）：</p>
 * <ul>
 *     <li>{@code local}：Flink 部署在 TIS 所在节点（历史行为，默认值）。flink 进程离线运行
 *     （-DnotFetchFromCenterRepository=true），与 TIS console 共享本机 dataDir 中已就绪的 tpi 插件</li>
 *     <li>{@code remote}：通过 SSH 在远端主机上部署 Flink，要求远端已预置 flinkDeployDir。
 *     flink 进程在线运行（不写离线标记），首次任务提交时经中心仓库自动同步插件与 per-app tpi
 *     （flink/&lt;appName&gt;.tpi 仅存在于任务 manifest，远端离线无法获取）</li>
 * </ul>
 *
 * <p>需求说明文件：requirment/add-ai-assist-standalone-flink-deployment-processing.md</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2025/12/5
 */
public class StandaloneFlinkDeployingAIAssistSupport extends AIAssistSupport<Standalone> {

    private static final Logger logger = LoggerFactory.getLogger(StandaloneFlinkDeployingAIAssistSupport.class);

    public static final String KEY_FIELD_TM_MEMORY = "tmMemory";
    // public static final String KEY_FIELD_NAME = "name";
    public static final String KEY_FIELD_DATA_DIR = "dataDir";
    public static final String KEY_FIELD_FLINK_DEPLOY_DIR = "flinkDeployDir";
    public static final String KEY_FIELD_DEPLOY_MODE = "deployMode";
    public static final String KEY_IDENTITY_NAME = "flink_standalone_deploy_ai_assist";
    private static final String FLINK_PACKAGE_NAME = "flink-tis-1.20.1";
    private static final String FLINK_PACKAGE_TAR_NAME = FLINK_PACKAGE_NAME + "-bin.tar.gz";
    private static final long JM_MEMORY_MB = 1600; // JobManager memory in MB
    private static final int DEFAULT_SSH_PORT = 22;
    private static final int STARTUP_WAIT_SECONDS = 5;
    private static final int VERIFY_MAX_RETRIES = 3;
    private static final int VERIFY_RETRY_INTERVAL_SECONDS = 2;
    private static final int REST_PROBE_TIMEOUT_MS = 2000;

    @FormField(ordinal = 0, identity = true, type = FormFieldType.INPUTTEXT, validate = {Validator.require, Validator.identity})
    public String name;

    /**
     * flink 部署的目录（local=TIS所在节点路径；remote=远端主机路径）
     */
    @FormField(ordinal = 2, type = FormFieldType.INPUTTEXT, validate = {Validator.require, Validator.absolute_path})
    public String flinkDeployDir;

    @FormField(ordinal = 3, type = FormFieldType.INPUTTEXT, validate = {Validator.require, Validator.absolute_path})
    public String dataDir;

    @FormField(ordinal = 4, type = FormFieldType.INT_NUMBER, validate = {Validator.require, Validator.integer})
    public Integer slot;

    @FormField(ordinal = 5, type = FormFieldType.MEMORY_SIZE_OF_MEGA, validate = {Validator.require})
    public com.qlangtech.tis.plugin.MemorySize tmMemory;

    @FormField(ordinal = 6, type = FormFieldType.INT_NUMBER, advance = false, validate = {Validator.require, Validator.integer})
    public Integer port;

    /**
     * 部署策略（多态插件类）：local 本机部署 / remote 远端SSH部署
     * （目标主机地址 host 与 SSH 参数由 RemoteDeployMode 承载）
     */
    @FormField(ordinal = 7, validate = {Validator.require})
    public DeployMode deployMode = new LocalDeployMode();

    /**
     * XStream 不走构造器与字段初值：旧存量 XML 缺 deployMode 元素时反序列化得 null，此处兜底为本地部署
     * （宿主字段四件套之一，见 off/on 多态改造先例）
     */
    private Object readResolve() {
        if (this.deployMode == null) {
            this.deployMode = new LocalDeployMode();
        }
        return this;
    }

    @Override
    public String getDescription() {
        return "当前节点还没有安装Standalone Flink Cluster，现在开始部署吧";
    }

    @Override
    public boolean environmentSupport() {
        if (SystemUtils.IS_OS_WINDOWS) {
            return false;
        }
        return getDeployMode().environmentSupport();
    }

    @Override
    public Standalone startProcess(IAgentContext agentContext, IPluginContext pluginContext, Context context) {

        agentContext.sendLLMStatus(LLMProvider.LLMChatPhase.Start, "Starting Flink Standalone deployment process..."
                + (getDeployMode() instanceof RemoteDeployMode ? " (on remote host:" + getHost() + ")" : " (on local host)"));
        boolean hasFaild = false;
        try (DeployExecChannel channel = createExecChannel()) {
            // Step 1: Check if Flink is already running
            if (isFlinkRunning()) {
                logger.info("Flink is already running on {}:{}, reusing existing cluster", getHost(), this.port);
                return createNewFlinkCluster(agentContext, pluginContext, context);
            }

            // Step 2: Validate flinkDeployDir
            validateFlinkDeployDir(channel);

            // Step 3: Validate dataDir structure
            validateDataDir(channel);

            // Step 4: Check and deploy Flink if necessary
            String flinkHomePath = joinPath(this.flinkDeployDir, FLINK_PACKAGE_NAME);
            if (!channel.pathExists(flinkHomePath)) {
                logger.info("Flink not found at {}, starting deployment...", flinkHomePath);
                downloadAndExtractFlink(channel, flinkHomePath, (percent) -> {
                    // 进度按10%粒度上报，避免刷屏
                    if (percent % 10 == 0) {
                        agentContext.sendMessage("Flink部署包传输进度：" + percent + "%");
                    }
                });
            } else {
                logger.info("Flink already exists at {}, skipping download", flinkHomePath);
            }

            // Step 5: Validate system memory
            validateSystemMemory(channel);

            // Step 6: Modify Flink configuration
            modifyFlinkConfiguration(channel, flinkHomePath);

            // Step 7: Start Flink cluster
            startFlinkCluster(channel, flinkHomePath);

            // Step 8: Verify Flink is running
            verifyFlinkStartup();

            // Step 9: Create and return Standalone instance
            logger.info("Flink Standalone deployment completed successfully");
            return createNewFlinkCluster(agentContext, pluginContext, context);

        } catch (Exception e) {
            hasFaild = true;
            agentContext.sendLLMStatus(LLMProvider.LLMChatPhase.ERROR, e.getMessage());
            throw new RuntimeException("Failed to deploy Flink Standalone cluster", e);
        } finally {
            if (!hasFaild) {
                agentContext.sendLLMStatus(LLMProvider.LLMChatPhase.Complete, null);
            }
        }
    }

    /**
     * 运行期自动部署兜底入口（非 AI Assist 链路，如 {@code Standalone.beforeDeploy} 触发）：
     * null-object agentContext + 命名 pluginContext + 脱离 web 环境的空 turbine Context 组合
     */
    public Standalone startProcess() {
        return this.startProcess(IAgentContext.createNull()
                , IPluginContext.namedContext(KEY_IDENTITY_NAME), new DefaultContext());
    }

    /**
     * 按部署策略创建执行通道（策略行为在 DeployMode 子类中多态分发）
     */
    protected DeployExecChannel createExecChannel() {
        return getDeployMode().createExecChannel();
    }

    public DeployMode getDeployMode() {
        return this.deployMode == null ? new LocalDeployMode() : this.deployMode;
    }

    /**
     * 部署目标主机地址：多态委托 {@link DeployMode#getHost()}（local=TIS本机地址；remote=SSH目标主机）
     */
    public String getHost() {
        return getDeployMode().getHost();
    }

    /**
     * Check if Flink is already running：统一按注册地址 host:port 的 REST 探活（本机/远端模式同语义）
     */
    private boolean isFlinkRunning() {
        HttpURLConnection connection = null;
        try {
            connection = (HttpURLConnection) new URL("http://" + getHost() + ":" + this.port + "/overview")
                    .openConnection();
            connection.setConnectTimeout(REST_PROBE_TIMEOUT_MS);
            connection.setReadTimeout(REST_PROBE_TIMEOUT_MS);
            return connection.getResponseCode() == HttpURLConnection.HTTP_OK;
        } catch (IOException e) {
            return false;
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    /**
     * Validate flinkDeployDir exists and is writable
     */
    private void validateFlinkDeployDir(DeployExecChannel channel) {
        if (!channel.pathExists(this.flinkDeployDir)) {
            throw new IllegalStateException("Flink deploy directory does not exist: " + this.flinkDeployDir
                    + deployDirHint());
        }
        if (!channel.isWritableDir(this.flinkDeployDir)) {
            throw new IllegalStateException("No write permission for Flink deploy directory: " + this.flinkDeployDir);
        }
        logger.info("Validated Flink deploy directory: {}", this.flinkDeployDir);
    }

    private String deployDirHint() {
        if (getDeployMode() instanceof RemoteDeployMode) {
            return " (远端部署模式要求该目录已存在于目标主机：" + getHost() + ")";
        }
        return "";
    }

    /**
     * Validate/prepare dataDir structure (libs/plugins)：初始安装时 dataDir 尚不存在属正常态——这里按
     * mkdir -p 语义幂等创建目录结构（本机/远端通道同走 exec），创建失败再报错。
     * <p>offline 部署（{@link DeployMode#notFetchFromCenterRepository()} 为 true，即 local 模式）时
     * flink 进程不再经中心仓库在线同步插件，部署期即校验 plugins 目录中已含 .tpi 插件文件，
     * 不满足直接拦截（避免拖到首次任务提交时才在 flink 节点上报误导性的
     * {@code have not found any plugin} 错误）；online 部署（remote 模式）首次任务提交时会自动同步，跳过该校验</p>
     */
    void validateDataDir(DeployExecChannel channel) {
        String pluginsDir = joinPath(joinPath(this.dataDir, SUB_DIR_LIBS), KEY_TIS_PLUGIN_ROOT);
        ExecResult mkdirResult = channel.exec("mkdir -p " + SshExecChannel.shQuote(pluginsDir));
        if (!mkdirResult.success() || !channel.pathExists(pluginsDir)) {
            throw new IllegalStateException("Failed to create data directory structure: " + pluginsDir
                    + ", detail:" + mkdirResult.combinedOutput());
        }

        if (!channel.isWritableDir(this.dataDir)) {
            throw new IllegalStateException("No write permission for data directory: " + this.dataDir);
        }

        if (getDeployMode().notFetchFromCenterRepository()) {
            ExecResult listResult = channel.exec("ls -1 " + SshExecChannel.shQuote(pluginsDir));
            boolean hasTpi = listResult.success() && containsTpiFile(listResult.stdout());
            if (!hasTpi) {
                throw new IllegalStateException("offline deploy mode requires tpi plugins ready in:" + pluginsDir
                        + " but none found"
                        + "，请将 dataDir 指向 TIS 所在节点数据目录（共享已安装插件），或手工同步 libs/plugins/*.tpi 后重试");
            }
        }

        logger.info("Validated dataDir structure: {}", pluginsDir);
    }

    /**
     * ls -1 输出中是否含 .tpi 插件文件
     */
    static boolean containsTpiFile(String lsOutput) {
        if (StringUtils.isEmpty(lsOutput)) {
            return false;
        }
        for (String line : lsOutput.split("\n")) {
            if (StringUtils.endsWith(StringUtils.trim(line), PluginManager.PACAKGE_TPI_EXTENSION)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Download and extract Flink tarball
     */
    private void downloadAndExtractFlink(DeployExecChannel channel, String flinkHomePath, IntConsumer progress) throws IOException {
        // 解压落点显式指定为 flink 主目录（flinkDeployDir/flink-tis-1.20.1）：实际发行包内不含一级目录
        // （bin/conf/lib 直接在 tar 根上），解压到 flinkDeployDir 会把内容平铺污染该目录、主目录永不出现
        channel.installTarPkg(FLINK_PACKAGE_TAR_NAME, flinkHomePath, progress);

        // 解压后的 bin 目录下启动脚本加执行权限（chmod 经由 exec 通道，本机/远端逻辑一致）
        String binDirPath = joinPath(joinPath(this.flinkDeployDir, FLINK_PACKAGE_NAME), "bin");
        ExecResult chmodResult = channel.exec("find " + SshExecChannel.shQuote(binDirPath)
                + " -name '*.sh' -exec chmod +x {} \\;");
        if (!chmodResult.success()) {
            throw new IllegalStateException("Flink start script is not executable, chmod failed:"
                    + chmodResult.combinedOutput());
        }
    }

    /**
     * Validate system has enough memory
     */
    private void validateSystemMemory(DeployExecChannel channel) {

        long totalPhysicalMemoryMB = channel.totalPhysicalMemoryMB();
        if (totalPhysicalMemoryMB <= 0) {
            logger.warn("Cannot determine system memory, skipping memory validation");
            return;
        }
        long requiredMemoryMB = (getTaskmanagerMemory()) + JM_MEMORY_MB;
        long availableMemoryMB = (long) (totalPhysicalMemoryMB * 0.8);

        logger.info("System memory - Total: {}MB, Required: {}MB (TM: {}MB + JM: {}MB), Available(80%): {}MB",
                totalPhysicalMemoryMB, requiredMemoryMB,
                this.tmMemory.getBytes() / (1024 * 1024), JM_MEMORY_MB, availableMemoryMB);

        if (requiredMemoryMB > availableMemoryMB) {
            throw new IllegalStateException(String.format(
                    "Insufficient system memory. Required: %dMB, Available: %dMB (80%% of %dMB total)",
                    requiredMemoryMB, availableMemoryMB, totalPhysicalMemoryMB));
        }
    }

    private int getTaskmanagerMemory() {
        return (this.tmMemory.getMebiBytes()) * this.slot;
    }

    /**
     * Modify Flink config.yaml with required settings (idempotent)
     */
    private void modifyFlinkConfiguration(DeployExecChannel channel, String flinkHomePath) {
        String configPath = joinPath(flinkHomePath, "conf/config.yaml");

        byte[] configContent;
        try {
            configContent = channel.readFile(configPath);
        } catch (IOException e) {
            throw new RuntimeException("Flink config file not found or unreadable: " + configPath, e);
        }

        // Read YAML
        Yaml yaml = new Yaml();
        Map<String, Object> config = yaml.load(new ByteArrayInputStream(configContent));
        if (config == null) {
            config = new LinkedHashMap<>();
        }

        applyFlinkConfigModification(config);

        // Write back YAML

        // Write back YAML
        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        options.setPrettyFlow(true);
        Yaml yamlWriter = new Yaml(options);

        StringWriter writer = new StringWriter();
        yamlWriter.dump(config, writer);

        try {
            channel.writeFile(configPath, writer.toString().getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new RuntimeException("Failed to write Flink configuration file:" + configPath, e);
        }

        logger.info("Modified Flink configuration: {}", configPath);
    }

    /**
     * 按当前实例参数修改 Flink config.yaml（幂等：重复执行结果一致）。
     * <p>offline 标记（-DnotFetchFromCenterRepository=true）按 {@link DeployMode#notFetchFromCenterRepository()}
     * 多态决定：仅 local 模式追加（与 TIS console 共享本机 dataDir 中已就绪的 tpi 插件）；remote 模式不追加
     * （首次任务提交须经中心仓库在线同步 per-app tpi）。两条旧值清除保持无条件——已部署 remote 集群
     * config.yaml 中的残留离线标记会在下次 startProcess 时被清除</p>
     */
    void applyFlinkConfigModification(Map<String, Object> config) {
        config.put("taskmanager.numberOfTaskSlots", this.slot);
        config.put("taskmanager.memory.process.size", (this.getTaskmanagerMemory()) + "m");
        config.put("rest.port", this.port);

        // Modify env.java.opts.all
        String[] javaOpts = new String[]{"env", "java", "opts", "all"};
        String existingJavaOpts = (String) getNestedValue(config, javaOpts);
        String dataDirOpt = " -Ddata.dir=" + this.dataDir;
        boolean notFetch = getDeployMode().notFetchFromCenterRepository();
        String notFetchOpt = notFetch ? " -D" + CenterResource.KEY_notFetchFromCenterRepository + "=true" : StringUtils.EMPTY;

        String newJavaOpts;
        if (StringUtils.isEmpty(existingJavaOpts)) {
            newJavaOpts = dataDirOpt.trim() + notFetchOpt;
        } else {
            // Remove existing options if present (idempotent)；offline 标记无条件清除，按需重新追加
            String tempOpts = existingJavaOpts.replaceAll("\\s*-Ddata\\.dir=[^\\s]+", "");
            tempOpts = tempOpts.replaceAll("\\s*-D" + CenterResource.KEY_notFetchFromCenterRepository + "=[^\\s]+", "");
            newJavaOpts = tempOpts + dataDirOpt + notFetchOpt;
        }

        setNestedValue(config, newJavaOpts, javaOpts);
    }

    /**
     * Get nested value from map
     */
    @SuppressWarnings("unchecked")
    private Object getNestedValue(Map<String, Object> map, String... keys) {
        Map<String, Object> current = map;
        for (int i = 0; i < keys.length - 1; i++) {
            Object value = current.get(keys[i]);
            if (value instanceof Map) {
                current = (Map<String, Object>) value;
            } else {
                return null;
            }
        }
        return current.get(keys[keys.length - 1]);
    }

    /**
     * Set nested value in map
     */
    @SuppressWarnings("unchecked")
    private void setNestedValue(Map<String, Object> map, Object value, String... keys) {
        Map<String, Object> current = map;
        for (int i = 0; i < keys.length - 1; i++) {
            Object obj = current.get(keys[i]);
            if (!(obj instanceof Map)) {
                Map<String, Object> newMap = new LinkedHashMap<>();
                current.put(keys[i], newMap);
                current = newMap;
            } else {
                current = (Map<String, Object>) obj;
            }
        }
        current.put(keys[keys.length - 1], value);
    }

    /**
     * Start Flink cluster using start-cluster.sh
     */
    private void startFlinkCluster(DeployExecChannel channel, String flinkHomePath) {
        String startScriptPath = joinPath(joinPath(flinkHomePath, "bin"), "start-cluster.sh");
        if (!channel.pathExists(startScriptPath)) {
            throw new IllegalStateException("Flink start script not found: " + startScriptPath);
        }

        // start-cluster.sh 内部通过 flink-daemon.sh 以 nohup 守护启动 JM/TM，脚本自身执行完即退出，
        // 守护进程不持有 exec 通道的 stdout 管道，因此本机/远端均可直接前台执行
        ExecResult result = channel.exec(SshExecChannel.shQuote(startScriptPath), Duration.ofMinutes(3));
        if (!result.success()) {
            throw new RuntimeException("Flink start script failed with exit code " + result.exitCode()
                    + "\nOutput:\n" + result.combinedOutput());
        }

        logger.info("Flink start script completed, waiting {}s for startup...", STARTUP_WAIT_SECONDS);
        try {
            TimeUnit.SECONDS.sleep(STARTUP_WAIT_SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Flink startup was interrupted", e);
        }
    }

    /**
     * Verify Flink is running by checking REST API
     */
    private void verifyFlinkStartup() {
        for (int i = 0; i < VERIFY_MAX_RETRIES; i++) {
            if (isFlinkRunning()) {
                logger.info("Flink cluster verified running on {}:{}", getHost(), this.port);
                return;
            }

            if (i < VERIFY_MAX_RETRIES - 1) {
                logger.warn("Flink not yet available, retrying in {}s... ({}/{})",
                        VERIFY_RETRY_INTERVAL_SECONDS, i + 1, VERIFY_MAX_RETRIES);
                try {
                    TimeUnit.SECONDS.sleep(VERIFY_RETRY_INTERVAL_SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Flink startup verification was interrupted", e);
                }
            }
        }

        throw new RuntimeException("Flink cluster failed to start after " + VERIFY_MAX_RETRIES + " verification attempts");
    }

    /**
     * 创建新的Standalone部署方式的实例
     *
     * @param pluginContext
     * @param context
     * @return
     */
    private Standalone createNewFlinkCluster(IAgentContext agentContext, IPluginContext pluginContext, Context context) {
        IPluginStore<FlinkCluster> flinkClusterStore = FlinkCluster.getFlinkClusterStore();
        List<FlinkCluster> clusters = new ArrayList<>(flinkClusterStore.getPlugins());

        FlinkCluster flinkCluster = new FlinkCluster();
        IdentityName newClusterId = IdentityName.createNewPrimaryFieldValue(IFlinkCluster.KEY_DISPLAY_NAME, clusters);
        flinkCluster.name = newClusterId.identityValue();
        flinkCluster.jobManagerAddress = getHost() + ":" + this.port;
        flinkCluster.maxRetry = FLINK_DEFAULT_RETRY_MAX_ATTEMPTS;
        flinkCluster.retryDelay = RestOptions.RETRY_DELAY.defaultValue().toMillis();

        AttrVals attrVals = new DescribableJSON(flinkCluster).getPostAttribute().getAttrVals();
        PluginEqualResult isEqual = null;
        // FlinkCluster findCluster = null;
        for (FlinkCluster existCluster : clusters) {
            isEqual = attrVals.isPluginEqual(existCluster);
            if (isEqual.isEqual()) {
                flinkCluster = existCluster;
                break;
            }
        }

        // 如果不存在
        if (isEqual == null || !isEqual.isEqual()) {
            // 保存新的实例
            List<Descriptor.ParseDescribable<FlinkCluster>> dlist = Lists.newArrayList();
            clusters.add(flinkCluster);
            for (FlinkCluster cluster : clusters) {
                dlist.add(new Descriptor.ParseDescribable<>(cluster));
            }
            flinkClusterStore.setPlugins(pluginContext, Optional.of(context), dlist);
        }

        agentContext.sendMessage("Flink Standalone Cluster：'" + flinkCluster.name + "'已经创建成功", new PayloadLink("打开",
                flinkCluster.getJobManagerAddress().getUrl()));

        Standalone standalone = new Standalone();
        standalone.flinkCluster = flinkCluster.name;
        return standalone;
    }

    @Override
    public StandaloneFlinkDeployingAIAssistSupport createConfigInstance() {
        return this;
    }

    @Override
    public String identityValue() {
        return name;
    }

    static String joinPath(String parent, String child) {
        if (StringUtils.isEmpty(parent)) {
            return child;
        }
        if (parent.endsWith("/")) {
            return parent + child;
        }
        return parent + "/" + child;
    }

    @TISExtension
    public static class DefaultDesc extends BasicParamsConfigDescriptor {
        protected final FlinkPropAssist.Options<StandaloneFlinkDeployingAIAssistSupport> opts;


        public DefaultDesc() {
            super(KEY_IDENTITY_NAME);
            this.opts = FlinkPropAssist.createOpts(this);
            opts.add("tmMemory", FlinkPropAssist.TISFlinkProp.create(TaskManagerOptions.TOTAL_PROCESS_MEMORY)
                            .overwriteDft((MemorySize.ofMebiBytes(1728)))
                    , (fm) -> {
                        if (fm.tmMemory == null) {
                            return null;
                        }
                        return new MemorySize(fm.tmMemory.getBytes());
                    }
            );
        }

        @Override
        protected boolean verify(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            return this.validateAll(msgHandler, context, postFormVals);
        }

        public boolean validateName(IFieldErrorHandler msgHandler, Context context, String fieldName, String value) {
            if (!KEY_IDENTITY_NAME.equals(value)) {
                msgHandler.addFieldError(context, fieldName, "必须为：" + KEY_IDENTITY_NAME);
                return false;
            }
            return true;
        }

        public boolean validateSlot(IFieldErrorHandler msgHandler, Context context, String fieldName, String value) {
            final int minSlot = 1;
            final int maxSlot = 5;
            if (Integer.parseInt(value) < minSlot) {
                msgHandler.addFieldError(context, fieldName, "不能小于" + minSlot);
                return false;
            }
            if (Integer.parseInt(value) > maxSlot) {
                msgHandler.addFieldError(context, fieldName, "不能大于" + maxSlot);
                return false;
            }
            return true;
        }


        @Override
        protected boolean validateAll(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {

            StandaloneFlinkDeployingAIAssistSupport aiAssist = postFormVals.newInstance();

            // remote 模式的必填校验（host/sshUser/authMethod/sshPassword/私钥路径）
            // 由各多态子类字段上的静态 Validator 承担，框架校验链自动走嵌套子表单

            final DeployExecChannel channel;
            try {
                channel = aiAssist.createExecChannel();
            } catch (Exception e) {
                msgHandler.addFieldError(context, KEY_FIELD_DEPLOY_MODE, "SSH连接失败：" + e.getMessage());
                return false;
            }

            try (channel) {
                try {
                    aiAssist.validateSystemMemory(channel);
                } catch (Exception e) {
                    msgHandler.addFieldError(context, KEY_FIELD_TM_MEMORY, e.getMessage());
                    return false;
                }

                try {
                    aiAssist.validateDataDir(channel);
                } catch (Exception e) {
                    msgHandler.addFieldError(context, KEY_FIELD_DATA_DIR, e.getMessage());
                    return false;
                }

                try {
                    aiAssist.validateFlinkDeployDir(channel);
                } catch (Exception e) {
                    msgHandler.addFieldError(context, KEY_FIELD_FLINK_DEPLOY_DIR, e.getMessage());
                    return false;
                }

                return true;
            } catch (Exception e) {
                msgHandler.addFieldError(context, KEY_FIELD_DEPLOY_MODE, "校验失败：" + e.getMessage());
                return false;
            }
        }
    }
}
