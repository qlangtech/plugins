package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import java.io.IOException;
import java.time.Duration;
import java.util.function.IntConsumer;

/**
 * Flink Standalone 部署的「执行通道」抽象：同一套部署编排逻辑，既可作用于本机（{@link LocalExecChannel}），
 * 也可通过 SSH 作用于远端主机（{@link SshExecChannel}）。
 *
 * <p>通道是部署器（StandaloneFlinkDeployingAIAssistSupport）与目标机器之间唯一的 I/O 出入口，
 * 部署步骤本身（目录校验、config.yaml 幂等修改、启动、探活）不感知目标机器是本机还是远端。</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 * @see LocalExecChannel
 * @see SshExecChannel
 */
public interface DeployExecChannel extends AutoCloseable {

    Duration DEFAULT_EXEC_TIMEOUT = Duration.ofSeconds(30);

    /**
     * 执行一段 shell 脚本（/bin/sh 语义），阻塞直到脚本退出或超时
     *
     * @param script  完整脚本内容，调用方负责对路径做单引号转义
     * @param timeout 最长等待时间，超时抛出异常并中止执行
     */
    ExecResult exec(String script, Duration timeout);

    default ExecResult exec(String script) {
        return exec(script, DEFAULT_EXEC_TIMEOUT);
    }

    boolean pathExists(String path);

    boolean isWritableDir(String path);

    byte[] readFile(String path) throws IOException;

    void writeFile(String path, byte[] content) throws IOException;

    /**
     * 目标机器物理内存总量（MB），无法探测时返回负值（调用方跳过内存校验）
     */
    long totalPhysicalMemoryMB();

    /**
     * 从 TIS 更新中心下载 tar 部署包，将包内条目按 tar 内路径直接解压到目标目录
     * （不依赖 tar 包自带一级目录；目录不存在则自动创建）
     *
     * @param tarPkgName      更新中心中的包名，如 flink-tis-1.20.1-bin.tar.gz
     * @param targetDirPath   解压目标目录
     * @param progressPercent 传输进度回调（0-100），可为 null；回调可能来自其他线程
     */
    void installTarPkg(String tarPkgName, String targetDirPath, IntConsumer progressPercent) throws IOException;

    @Override
    void close();
}
