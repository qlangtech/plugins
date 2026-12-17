package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.jcraft.jsch.JSch;
import com.jcraft.jsch.Session;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;

/**
 * SSH 认证方式（多态 Describable），凭据字段由各子类收编：
 *
 * <ul>
 *     <li>{@link PasswordAuthMethod} —— 密码认证（sshPassword）</li>
 *     <li>{@link PrivateKeyAuthMethod} —— 私钥文件认证（sshPrivateKeyPath + hostKeyFingerprint）</li>
 * </ul>
 *
 * <p>基类零 {@code @FormField} 字段、不需要自己的 .json。</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public abstract class AuthMethod implements Describable<AuthMethod> {

    /**
     * 在 SSH 会话建立前应用本认证方式的凭据（password→setPassword；privateKey→addIdentity）
     */
    public abstract void applyAuth(JSch jsch, Session session);

    /**
     * SSH 会话建立后校验远端主机公钥指纹；默认不校验，{@link PrivateKeyAuthMethod} 覆写严格比对。
     * 连接后校验的前提是 {@code StrictHostKeyChecking=no}（jsch 会保存远端 HostKey 供回读）。
     */
    public void verifyHostKey(JSch jsch, Session session) {
        // 默认不校验
    }

    public abstract static class BasicDescriptor extends Descriptor<AuthMethod> {
    }
}
