package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.qlangtech.tis.extension.model.UpdateCenter;
import org.apache.commons.io.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;

/**
 * 本机执行通道：所有 I/O 与命令执行都发生在 TIS 进程所在机器上
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class LocalExecChannel implements DeployExecChannel {

    private static final Logger logger = LoggerFactory.getLogger(LocalExecChannel.class);
    private static final Duration PROCESS_WAIT_TIMEOUT = Duration.ofMinutes(10);

    @Override
    public ExecResult exec(String script, Duration timeout) {
        try {
            ProcessBuilder pb = new ProcessBuilder("/bin/sh", "-c", script);
            pb.redirectErrorStream(true);
            Process process = pb.start();

            // 读取放在独立守护线程：进程无输出挂死、或脚本派生的守护进程持有管道时，
            // 都不会阻塞主线程的 waitFor 超时判定
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            Thread reader = new Thread(() -> {
                byte[] buf = new byte[4096];
                try (InputStream in = process.getInputStream()) {
                    int n;
                    while ((n = in.read(buf)) > 0) {
                        output.write(buf, 0, n);
                    }
                } catch (IOException e) {
                    logger.warn("read process output error", e);
                }
            });
            reader.setDaemon(true);
            reader.start();

            boolean finished = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (!finished) {
                process.destroyForcibly();
                throw new IllegalStateException("exec timeout after " + timeout + ", script:" + script);
            }
            reader.join(TimeUnit.SECONDS.toMillis(5));
            int exitCode = process.exitValue();
            return new ExecResult(exitCode, output.toString(StandardCharsets.UTF_8), null);
        } catch (IOException e) {
            throw new RuntimeException("exec script failed:" + script, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("exec script interrupted:" + script, e);
        }
    }

    @Override
    public boolean pathExists(String path) {
        return new File(path).exists();
    }

    @Override
    public boolean isWritableDir(String path) {
        File dir = new File(path);
        return dir.isDirectory() && dir.canWrite();
    }

    @Override
    public byte[] readFile(String path) throws IOException {
        return Files.readAllBytes(new File(path).toPath());
    }

    @Override
    public void writeFile(String path, byte[] content) throws IOException {
        Files.write(new File(path).toPath(), content);
    }

    @Override
    public long totalPhysicalMemoryMB() {
        OperatingSystemMXBean osBean = ManagementFactory.getOperatingSystemMXBean();
        if (osBean instanceof com.sun.management.OperatingSystemMXBean sunOsBean) {
            return sunOsBean.getTotalPhysicalMemorySize() / (1024 * 1024);
        }
        logger.warn("Cannot determine system memory");
        return -1;
    }

    @Override
    public void installTarPkg(String tarPkgName, String targetDirPath, IntConsumer progressPercent) throws IOException {
        File targetDir = new File(targetDirPath);
        if (!targetDir.exists() && !targetDir.mkdirs()) {
            throw new IOException("Failed to create directory:" + targetDir.getAbsolutePath());
        }
        // 流式下载边解压，tar 包不在本地磁盘落盘
        UpdateCenter.copyTarToLocal(tarPkgName, targetDir, java.util.Optional.empty());
        if (progressPercent != null) {
            progressPercent.accept(100);
        }
    }

    @Override
    public void close() {
        // 本机通道无需释放资源
    }
}
