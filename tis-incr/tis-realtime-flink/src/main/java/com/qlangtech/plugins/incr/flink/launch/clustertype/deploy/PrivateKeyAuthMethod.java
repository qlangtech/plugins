package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.jcraft.jsch.JSch;
import com.jcraft.jsch.Session;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugins.incr.flink.launch.clustertype.deploy.DftValHelper;
import org.apache.commons.lang.StringUtils;

/**
 * 私钥文件认证：登录凭据为 TIS 所在节点上的 SSH 私钥文件（默认 ~/.ssh/id_rsa），
 * 可选填写远端主机公钥指纹做严格主机校验。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class PrivateKeyAuthMethod extends AuthMethod {

    @FormField(ordinal = 0, type = FormFieldType.INPUTTEXT, validate = {Validator.require, Validator.absolute_path})
    public String sshPrivateKeyPath;

    @FormField(ordinal = 1, type = FormFieldType.INPUTTEXT)
    public String hostKeyFingerprint;

    /**
     * 解析后的私钥绝对路径：null 兜底默认 ~/.ssh/id_rsa；用户手填 {@code ~/...} 形态时展开 user.home
     */
    public String getResolvedPrivateKeyPath() {
        String path = this.sshPrivateKeyPath != null ? this.sshPrivateKeyPath : DftValHelper.privateKeyPath();
        if (path.startsWith("~")) {
            path = System.getProperty("user.home") + path.substring(1);
        }
        return path;
    }

    @Override
    public void applyAuth(JSch jsch, Session session) {
        try {
            jsch.addIdentity(getResolvedPrivateKeyPath());
        } catch (Exception e) {
            throw new IllegalStateException("load ssh private key failed:" + getResolvedPrivateKeyPath()
                    + " (不支持加密私钥), detail:" + e.getMessage(), e);
        }
    }

    @Override
    public void verifyHostKey(JSch jsch, Session session) {
        if (StringUtils.isEmpty(this.hostKeyFingerprint)) {
            return;
        }
        SshExecChannel.verifyFingerprint(jsch, session, this.hostKeyFingerprint);
    }

    @TISExtension
    public static class DftDesc extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "privateKey";
        }

        @Override
        public String shortComment() {
            return "私钥文件认证：使用TIS节点上的SSH私钥文件（默认~/.ssh/id_rsa），零输入直连";
        }
    }
}
