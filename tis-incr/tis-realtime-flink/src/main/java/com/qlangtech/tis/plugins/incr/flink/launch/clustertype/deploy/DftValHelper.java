package com.qlangtech.tis.plugins.incr.flink.launch.clustertype.deploy;

/**
 * Flink Standalone 部署插件的 json dftVal Groovy 表达式静态供给类。
 *
 * <p>⚠️ 本类包路径刻意与 deploy 包的兄弟类（{@code com.qlangtech.plugins.incr.flink...}）不同前缀：
 * json dftVal 的 Groovy 求值<b>仅对 {@code com.qlangtech.tis} 前缀开头的表达式生效</b>
 * （tis-plugin {@code PropertyType.buildPropertyTypes} 的 dftVal 前缀检查），
 * {@code System.getProperty(...)} 等原生表达式必须经本类包装后引用。</p>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class DftValHelper {

    /**
     * SSH 登录用户默认值：TIS 所在节点当前操作系统用户
     */
    public static String sshUser() {
        return System.getProperty("user.name");
    }

    /**
     * SSH 私钥文件默认路径：当前用户主目录下的 ~/.ssh/id_rsa
     */
    public static String privateKeyPath() {
        return System.getProperty("user.home") + "/.ssh/id_rsa";
    }
}
