package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import com.jcraft.jsch.JSch;
import com.jcraft.jsch.Session;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import org.apache.commons.lang.StringUtils;

/**
 * 密码认证：登录凭据为 SSH 登录密码
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class PasswordAuthMethod extends AuthMethod {

    @FormField(ordinal = 0, type = FormFieldType.PASSWORD, validate = {Validator.require})
    public String sshPassword;

    @Override
    public void applyAuth(JSch jsch, Session session) {
        if (StringUtils.isEmpty(this.sshPassword)) {
            throw new IllegalStateException("ssh password is empty, please set it first");
        }
        session.setPassword(this.sshPassword);
    }

    @TISExtension
    public static class DftDesc extends BasicDescriptor implements DescriptorUseableShortComment {
        @Override
        public String getDisplayName() {
            return "password";
        }

        @Override
        public String shortComment() {
            return "密码认证：输入目标主机SSH登录密码";
        }
    }
}
