package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.plugins.incr.flink.launch.clustertype.StandaloneFlinkDeployingAIAssistSupport;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugins.incr.flink.launch.clustertype.deploy.DftValHelper;
import com.qlangtech.tis.realtime.utils.NetUtils;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;

/**
 * 远端SSH部署：通过 SSH 在目标主机上部署 Flink Standalone。
 * 目标主机地址（host）与 SSH 连接参数由本子类承载；要求目标主机已预置 flinkDeployDir 与
 * dataDir（libs/plugins/*.tpi 已同步），校验不通过直接报错拦截。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class RemoteDeployMode extends DeployMode {

    private static final int DEFAULT_SSH_PORT = 22;
    /** REST 端口可达性探测超时（毫秒） */
    static final int REST_PROBE_TIMEOUT_MS = 2000;

    /**
     * SSH 目标主机地址（原为宿主插件顶层字段，现按部署策略归属本子类）
     */
    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT, advance = false, validate = {Validator.require, Validator.hostWithoutPort})
    public String host;

    @FormField(ordinal = 1, type = FormFieldType.INPUTTEXT, validate = {Validator.require})
    public String sshUser;

    @FormField(ordinal = 2, type = FormFieldType.INT_NUMBER, validate = {Validator.integer})
    public Integer sshPort;

    /**
     * SSH 认证方式（多态嵌套子表单：password / privateKey）
     */
    @FormField(ordinal = 3, validate = {Validator.require})
    public AuthMethod authMethod;

    @Override
    public DeployExecChannel createExecChannel() {
        if (this.authMethod == null) {
            throw new IllegalStateException("authMethod can not be null, please select auth method first");
        }
        return SshExecChannel.of(this.getHost(), getSshPort(), getSshUser(), this.authMethod);
    }

    @Override
    public boolean environmentSupport() {
        // 纯 Java SSH 客户端，docker 容器内只要网络可达目标主机即可用
        return true;
    }

    /**
     * 远端部署：不写 -DnotFetchFromCenterRepository（在线运行）。任务 manifest 恒携带 per-app tpi
     * （flink/&lt;appName&gt;.tpi，应用部署后才存在），远端节点只能经中心仓库在线同步获取；
     * 同时部署编排会在每次 startProcess 时幂等清除存量 config.yaml 中的离线标记
     */
    @Override
    public boolean notFetchFromCenterRepository() {
        return false;
    }

    // ===================================================================
    //  getter（json dftVal 兜底，物化完整子树约定：XStream 不走字段初值）
    // ===================================================================

    @Override
    public String getHost() {
        return this.host != null ? this.host : NetUtils.getHost();
    }

    public String getSshUser() {
        return this.sshUser != null ? this.sshUser : DftValHelper.sshUser();
    }

    public int getSshPort() {
        return this.sshPort != null ? this.sshPort : DEFAULT_SSH_PORT;
    }

    // ===================================================================
    //  远端 REST 端口可达性探测
    // ===================================================================

    /**
     * 远端 REST 端口可达性探测结果
     */
    enum ProbeResult {
        /** 已有服务监听（大概率已部署过 Flink，部署流程会复用现有集群） */
        OPEN,
        /** 连接被明确拒绝=网络路径通畅、端口未监听，属部署前置正常态 */
        REFUSED,
        /** 连接超时/主机不可达=疑似防火墙拦截或地址错误 */
        BLOCKED_OR_UNREACHABLE
    }

    /**
     * 探测 host:port 可达性，关键在区分「拒绝（网络通）」与「超时（疑似防火墙 DROP）」
     */
    static ProbeResult probeRestPort(String host, int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), REST_PROBE_TIMEOUT_MS);
            return ProbeResult.OPEN;
        } catch (ConnectException refused) {
            return ProbeResult.REFUSED;
        } catch (SocketTimeoutException timeout) {
            return ProbeResult.BLOCKED_OR_UNREACHABLE;
        } catch (IOException e) {
            // UnknownHost / NoRouteToHost 等一律视为不可达
            return ProbeResult.BLOCKED_OR_UNREACHABLE;
        }
    }

    @TISExtension
    public static class DftDesc extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "remote";
        }

        /**
         * 远端可连接性测试（本插件内嵌于 {@link StandaloneFlinkDeployingAIAssistSupport}，框架保证
         * 调用前父插件已通过校验）：
         * <ul>
         *     <li>SSH 连通+认证测试已在宿主 DefaultDesc.validateAll 阶段经 createExecChannel 完成，
         *     失败则不会走到本阶段；</li>
         *     <li>本阶段补测 Flink REST 端口（host 取本子表单实例、port 经 parentPostFormVals 取父插件，
         *     REST 端口与 SSH 端口不同，远端防火墙须对该端口放行）。</li>
         * </ul>
         */
        @Override
        public boolean secondVerify(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals, PostFormVals parentPostFormVals) {
            RemoteDeployMode remote = postFormVals.newInstance();
            StandaloneFlinkDeployingAIAssistSupport hostPlugin = parentPostFormVals.newInstance();

            String remoteHost = remote.getHost();
            ProbeResult probe = probeRestPort(remoteHost, hostPlugin.port);
            switch (probe) {
                case OPEN: {
                    // 已有服务监听，大概率是已部署的 Flink，部署流程会复用
                    msgHandler.addActionMessage(context, "主机 " + remoteHost + ":" + hostPlugin.port
                            + " 已有服务监听，部署时将复用现有集群");
                    return true;
                }
                case REFUSED: {
                    // 端口未监听但连接被明确拒绝=网络路径通畅，属部署前置正常态
                    return true;
                }
                default: {
                    msgHandler.addErrorMessage(context, "主机 " + remoteHost + " 的 Flink REST 端口 "
                            + hostPlugin.port + " 连接超时（疑似被防火墙拦截或地址不可达），"
                            + "远端部署要求该端口对TIS节点可访问");
                    return false;
                }
            }
        }

        /**
         * 目标主机地址可达性校验（自宿主 DefaultDesc 迁来，随 {@link RemoteDeployMode#host} 字段归属本描述符）
         */
        public boolean validateHost(IFieldErrorHandler msgHandler, Context context, String fieldName, String value) {
            if (!NetUtils.isReachable(value)) {
                msgHandler.addFieldError(context, fieldName, "地址不可用");
                return false;
            }
            return true;
        }

        @Override
        public String shortComment() {
            return "远端SSH部署：通过SSH在目标主机上部署Flink";
        }
    }
}
