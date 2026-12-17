package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import org.apache.commons.lang.StringUtils;

/**
 * 部署执行通道的命令执行结果
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public final class ExecResult {

    public static final int EXIT_CODE_UNKNOWN = -1;
    private final int exitCode;
    private final String stdout;
    private final String stderr;

    public ExecResult(int exitCode, String stdout, String stderr) {
        this.exitCode = exitCode;
        this.stdout = (stdout == null) ? StringUtils.EMPTY : stdout;
        this.stderr = (stderr == null) ? StringUtils.EMPTY : stderr;
    }

    public int exitCode() {
        return this.exitCode;
    }

    public String stdout() {
        return this.stdout;
    }

    public String stderr() {
        return this.stderr;
    }

    public boolean success() {
        return this.exitCode == 0;
    }

    public String combinedOutput() {
        StringBuilder sb = new StringBuilder();
        if (StringUtils.isNotBlank(this.stdout)) {
            sb.append(this.stdout);
        }
        if (StringUtils.isNotBlank(this.stderr)) {
            if (sb.length() > 0) {
                sb.append('\n');
            }
            sb.append(this.stderr);
        }
        return sb.toString();
    }

    @Override
    public String toString() {
        return "ExecResult{exitCode=" + exitCode + ", stdout=" + StringUtils.abbreviate(stdout, 128)
                + ", stderr=" + StringUtils.abbreviate(stderr, 128) + "}";
    }
}
