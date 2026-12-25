package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.jcraft.jsch.ChannelExec;
import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.JSch;
import com.jcraft.jsch.Session;
import com.jcraft.jsch.SftpProgressMonitor;
import com.qlangtech.tis.extension.model.UpdateCenterResource;
import com.qlangtech.tis.manage.common.ConfigFileContext.StreamProcess;
import com.qlangtech.tis.manage.common.HttpUtils;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Locale;
import java.util.function.IntConsumer;

/**
 * 远端 SSH 执行通道：通过 SSH exec 在远端主机上执行部署命令，文件读写走 SFTP
 *
 * <p>要求目标主机是 Linux 环境，且：</p>
 * <ul>
 *     <li>flinkDeployDir、dataDir 已在远端预置好（dataDir 中须已同步 TIS 的 libs/plugins/*.tpi）</li>
 *     <li>远端 flink 进程需要监听的 REST 端口对 TIS 节点可访问（不仅限于 SSH 端口）</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class SshExecChannel implements DeployExecChannel {

    private static final Logger logger = LoggerFactory.getLogger(SshExecChannel.class);
    private static final int SSH_CONNECT_TIMEOUT_MS = 10 * 1000;
    /** 大部署包（数百MB）SFTP 传输 + 远端解压留足余量 */
    private static final Duration SOCKET_TIMEOUT = Duration.ofMinutes(30);
    private static final Duration TAR_EXTRACT_TIMEOUT = Duration.ofMinutes(10);

    private final Session session;

    /**
     * SSH 连接参数
     *
     * @param hostKeyFingerprint 可为空；非空时在连接建立后严格比对远端主机公钥指纹
     *                           （jsch 默认 MD5 冒号分隔格式，如 aa:bb:...），不匹配立即断开抛错
     */
    private SshExecChannel(Session session) {
        this.session = session;
    }

    /**
     * 建立 SSH 连接，认证凭据与主机指纹校验策略由 {@link AuthMethod} 子类承载
     */
    public static SshExecChannel of(String host, int sshPort, String user, AuthMethod auth) {
        JSch jsch = new JSch();
        try {
            Session session = jsch.getSession(user, host, sshPort);
            // password→setPassword；privateKey→addIdentity
            auth.applyAuth(jsch, session);
            // jsch 在 accept-new/no 策略下连接后可通过 getHostKey() 拿到远端公钥，供指纹严格比对
            session.setConfig("StrictHostKeyChecking", "no");
            session.setTimeout((int) SOCKET_TIMEOUT.toMillis());
            session.connect(SSH_CONNECT_TIMEOUT_MS);
            try {
                auth.verifyHostKey(jsch, session);
            } catch (RuntimeException e) {
                session.disconnect();
                throw e;
            }
            return new SshExecChannel(session);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("SSH connect to " + user + "@" + host
                    + ":" + sshPort + " failed, detail:" + e.getMessage(), e);
        }
    }

    /**
     * 严格比对远端主机公钥指纹（jsch 默认 MD5 冒号分隔格式，如 aa:bb:...），不匹配立即抛错
     */
    public static void verifyFingerprint(JSch jsch, Session session, String expectFingerprint) {
        if (session.getHostKey() == null) {
            throw new IllegalStateException("can not fetch remote host key to verify fingerprint");
        }
        String actual = normalizeFingerprint(session.getHostKey().getFingerPrint(jsch));
        String expect = normalizeFingerprint(expectFingerprint);
        if (!StringUtils.equals(actual, expect)) {
            throw new IllegalStateException("remote host key fingerprint mismatch, expect:" + expectFingerprint
                    + " actual:" + session.getHostKey().getFingerPrint(jsch));
        }
    }

    static String normalizeFingerprint(String fingerprint) {
        return StringUtils.replace(fingerprint.toLowerCase(Locale.ROOT), ":", StringUtils.EMPTY).trim();
    }

    @Override
    public ExecResult exec(String script, Duration timeout) {
        ChannelExec channel = null;
        try {
            channel = (ChannelExec) session.openChannel("exec");
            channel.setCommand(script);
            channel.setInputStream(null);
            InputStream stdout = channel.getInputStream();
            InputStream stderr = channel.getErrStream();

            long connectTimeoutMs = Math.min(timeout.toMillis(), 10 * 1000);
            channel.connect((int) connectTimeoutMs);

            ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
            ByteArrayOutputStream errBuf = new ByteArrayOutputStream();
            long deadlineNanos = System.nanoTime() + timeout.toNanos();
            // 轮询读 + 截止时间判定：命令无输出挂死时也能按超时中止，不依赖流 EOF
            while (true) {
                drain(stdout, outBuf);
                drain(stderr, errBuf);
                if (channel.isClosed()) {
                    drain(stdout, outBuf);
                    drain(stderr, errBuf);
                    break;
                }
                if (System.nanoTime() > deadlineNanos) {
                    throw new IllegalStateException("ssh exec timeout after " + timeout + ", script:" + script);
                }
                Thread.sleep(50);
            }
            int exitCode = channel.getExitStatus();
            return new ExecResult(exitCode, outBuf.toString(StandardCharsets.UTF_8)
                    , errBuf.toString(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("ssh exec interrupted:" + script, e);
        } catch (Exception e) {
            throw new RuntimeException("ssh exec failed:" + script + ", detail:" + e.getMessage(), e);
        } finally {
            if (channel != null) {
                channel.disconnect();
            }
        }
    }

    private void drain(InputStream in, ByteArrayOutputStream buf) throws IOException {
        byte[] buffer = new byte[4096];
        while (in.available() > 0) {
            int n = in.read(buffer);
            if (n < 0) {
                break;
            }
            buf.write(buffer, 0, n);
        }
    }

    @Override
    public boolean pathExists(String path) {
        return exec("test -e " + shQuote(path)).success();
    }

    @Override
    public boolean isWritableDir(String path) {
        return exec("test -d " + shQuote(path) + " -a -w " + shQuote(path)).success();
    }

    @Override
    public byte[] readFile(String path) throws IOException {
        ChannelSftp sftp = null;
        try {
            sftp = (ChannelSftp) session.openChannel("sftp");
            sftp.connect((int) Math.min(30 * 1000, SOCKET_TIMEOUT.toMillis()));
            InputStream in = sftp.get(path);
            return in.readAllBytes();
        } catch (Exception e) {
            throw new IOException("read remote file failed:" + path + ", detail:" + e.getMessage(), e);
        } finally {
            if (sftp != null) {
                sftp.disconnect();
            }
        }
    }

    @Override
    public void writeFile(String path, byte[] content) throws IOException {
        ChannelSftp sftp = null;
        try {
            sftp = (ChannelSftp) session.openChannel("sftp");
            sftp.connect((int) Math.min(30 * 1000, SOCKET_TIMEOUT.toMillis()));
            sftp.put(new java.io.ByteArrayInputStream(content), path, ChannelSftp.OVERWRITE);
        } catch (Exception e) {
            throw new IOException("write remote file failed:" + path + ", detail:" + e.getMessage(), e);
        } finally {
            if (sftp != null) {
                sftp.disconnect();
            }
        }
    }

    @Override
    public long totalPhysicalMemoryMB() {
        ExecResult result = exec("awk '/MemTotal/ {print $2}' /proc/meminfo");
        if (!result.success()) {
            logger.warn("can not fetch remote memory total, output:{}", result.combinedOutput());
            return -1;
        }
        try {
            // /proc/meminfo MemTotal 单位 KB
            long kb = Long.parseLong(result.stdout().trim());
            return kb / 1024;
        } catch (NumberFormatException e) {
            logger.warn("parse remote memory total failed, output:{}", result.stdout());
            return -1;
        }
    }

    @Override
    public void installTarPkg(String tarPkgName, String targetDirPath, IntConsumer progressPercent) throws IOException {
        // 1. 更新中心的 tar 下载到本机临时文件（UpdateCenterResource 负责鉴权与地址拼装）
        URL tarUrl = UpdateCenterResource.getTISTarPkg(tarPkgName);
        File tempTar = Files.createTempFile("tis-flink-deploy-", ".tar.gz").toFile();
        try {
            // 远端目标目录不存在则创建（解压落点由调用方显式指定，如 flink 主目录；
            // SFTP 上传目标与后续 cd 解压都要求目录已存在）
            ExecResult mkdirResult = exec("mkdir -p " + shQuote(targetDirPath));
            if (!mkdirResult.success()) {
                throw new IOException("remote mkdir -p failed:" + targetDirPath
                        + ", detail:" + mkdirResult.combinedOutput());
            }

            HttpUtils.get(tarUrl, new StreamProcess<Void>() {
                @Override
                public Void p(int status, InputStream stream, java.util.Map<String, java.util.List<String>> headers)
                        throws IOException {
                    FileUtils.copyToFile(stream, tempTar);
                    return null;
                }
            });

            // 2. SFTP 上传到远端目标目录
            String remoteTarPath = targetDirPath + "/" + tarPkgName;
            ChannelSftp sftp = null;
            try {
                sftp = (ChannelSftp) session.openChannel("sftp");
                sftp.connect((int) Math.min(30 * 1000, SOCKET_TIMEOUT.toMillis()));
                sftp.put(tempTar.getAbsolutePath(), remoteTarPath, new SftpProgressMonitor() {
                    private long total;
                    private long transferred;
                    private int lastPercent = -1;

                    @Override
                    public void init(int op, String src, String dest, long max) {
                        this.total = max;
                    }

                    @Override
                    public boolean count(long delta) {
                        transferred += delta;
                        if (progressPercent != null && total > 0) {
                            int percent = (int) Math.min(99, transferred * 100 / total);
                            if (percent != lastPercent) {
                                lastPercent = percent;
                                progressPercent.accept(percent);
                            }
                        }
                        return true;
                    }

                    @Override
                    public void end() {
                    }
                }, ChannelSftp.OVERWRITE);
            } catch (Exception e) {
                throw new IOException("sftp upload failed:" + remoteTarPath + ", detail:" + e.getMessage(), e);
            } finally {
                if (sftp != null) {
                    sftp.disconnect();
                }
            }

            // 3. 远端解压并清理 tar 包
            ExecResult result = exec("cd " + shQuote(targetDirPath) + " && tar -xzf " + shQuote(tarPkgName)
                    + " && rm -f " + shQuote(tarPkgName), TAR_EXTRACT_TIMEOUT);
            if (!result.success()) {
                throw new IOException("remote extract tar failed, exit code:" + result.exitCode()
                        + ", output:" + result.combinedOutput());
            }
            if (progressPercent != null) {
                progressPercent.accept(100);
            }
        } finally {
            FileUtils.deleteQuietly(tempTar);
        }
    }

    public static String shQuote(String path) {
        return "'" + StringUtils.replace(path, "'", "'\\''") + "'";
    }

    @Override
    public void close() {
        if (this.session != null && this.session.isConnected()) {
            this.session.disconnect();
        }
    }
}
