# 需求说明
当TIS AI agent部署实时增量通道过程中，需要使用Standalone模式部署实时增量通道过程中，发现本地环境中还没有可用Standalone Flink Cluster
，需要在Agent执行流程执行自动部署Standalone模式的Flink Cluster

# 执行流程说明

部署自动部署Standalone模式的Flink Cluster分为以下几个步骤
1.  下载flink Standalone压缩包，
2.  解压下载的flink Standalone压缩包，（是否可以让下载和解压直接在内存中实现？不需要将压缩包在磁盘中临时保存），下载前需要校验StandaloneFlinkDeployingAIAssistSupport.this.flinkDeployDir指定的目录是否存在及是否有权限
3.  修改Flink的配置文件（flink-tis-1.20.1/conf/config.yaml，本地环境中我已经存放了一份，路径在/Users/mozhenghua/Downloads/flink-tis-1.20.1-bin (1)/conf/config.yaml），修改环境变量，需要修改的环境变量如下：
    1. 在jobmanager和taskmanager的启动java option配置中添加： -Ddata.dir=StandaloneFlinkDeployingAIAssistSupport.this.dataDir, "-D"+CenterResource.KEY_notFetchFromCenterRepository=true
    2. 修改taskmanager的启动`numberOfTaskSlots` 配置项为StandaloneFlinkDeployingAIAssistSupport.this.slot
    3. 修改taskmanager的启动的内存大小设置为，StandaloneFlinkDeployingAIAssistSupport.this.tmMemory ，需要加一个校验，当前机器节点是否有足够的内存，需要防止Flink 启动之后内存不足
    4. 修改Flink 暴露的的REST API Http 端口由默认的8081端口，设置成StandaloneFlinkDeployingAIAssistSupport.this.port
    
    修改Flink的配置文件，需要实现实现即使多次重复操作最终文件内容也是相同的（实现幂等）
4.  调用 Flink的启动脚本（flink-tis-1.20.1/bin/start-cluster.sh，路径在：/Users/mozhenghua/Downloads/flink-tis-1.20.1-bin (1)/bin/start-cluster.sh）启动Flink，如果不能正常启动需要报告错误信息

# 代码入口说明

已经写了一个骨架代码 StandaloneFlinkDeployingAIAssistSupport（路径为：tis-incr/tis-realtime-flink/src/main/java/com/qlangtech/plugins/incr/flink/launch/clustertype/StandaloneFlinkDeployingAIAssistSupport.java）
的startProcess() 函数

# v1 部署策略扩展说明（2026-12-17）

在原「本机部署」基础上，通过 `deployMode` 字段支持两种部署策略，部署编排逻辑共用一套
（执行通道抽象 `clustertype/deploy/DeployExecChannel`，本机实现 `LocalExecChannel`，
远端 SSH 实现 `SshExecChannel`，SSH 客户端使用 `com.github.mwiede:jsch`）：

## local（本机部署，默认值，兼容存量数据）
行为与原实现一致；`isFlinkRunning` 由「本机端口探测」统一改为「注册地址 host:port 的 REST 探活」。

## remote（远端SSH部署）
1. 通过 SSH exec 在目标主机上执行校验/解压/启动命令，文件读写走 SFTP
2. 支持密码认证与私钥文件认证两种方式（`authMethod`）
3. 可选填写主机公钥指纹（`hostKeyFingerprint`，MD5 格式），非空则严格比对
4. **要求远端预置**：flinkDeployDir 已存在且可写（dataDir 的 libs/plugins 预置要求已废止，
   见下方「offline 标记按 deployMode 多态拆分」）
5. 部署包传输：更新中心下载到 TIS 本地临时文件 → SFTP 上传（进度按 10% 粒度通过
   agentContext.sendMessage 上报）→ 远端 tar 解压 → 清理临时文件
6. 探活/启动验证统一走 `http://{host}:{port}/overview` REST 端点（远端防火墙须放行该端口）
7. **保存期远端可连接性测试（两段分工）**：SSH 连通+认证在宿主 `DefaultDesc.validateAll`
   （经 createExecChannel）；REST 端口可达性探测在 `RemoteDeployMode.DftDesc.secondVerify`
   （经 parentPostFormVals 取父插件 host/port）：端口已有监听→提示复用现有集群；
   连接被拒绝→网络通畅、尚未部署（放行）；连接超时→疑似防火墙拦截，报错拦截保存

## offline 标记按 deployMode 多态拆分（2026-12-25）

原实现（需求第 3.1 条）对所有部署模式一律写入 `-DnotFetchFromCenterRepository=true`，导致
remote 部署的 flink 节点首次任务提交时插件目录为空、TIS 初始化报
`have not found any plugin in :<dataDir>/libs/plugins`（`CenterResource.copyFromRemote2Local`
离线短路静默跳过全部下载）。根因有二：

1. v1 的「远端预置 libs/plugins」始终未实现（v2 遗留项），且实际不可实现——job manifest 恒携带
   per-app tpi 元数据（`flink/<appName>.tpi`，`PluginAndCfgsSnapshot.createFlinkIncrJobManifestCfgAttrs`），
   应用都是部署之后才创建的，远端离线永远拿不到它；
2. offline 的真实意图只是 local 模式下 flink 进程与 TIS console 共享本机 dataDir 中已就绪的 tpi。

修复：`DeployMode` 新增多态方法 `notFetchFromCenterRepository()`——`LocalDeployMode` 返回 true
（保持离线共享本机 tpi）、`RemoteDeployMode` 返回 false（不写该参数，在线同步）；config.yaml
修改逻辑中对离线标记的清除保持无条件（幂等修正已部署 remote 集群的残留标记）；local 模式
部署期校验 dataDir/libs/plugins 已含 .tpi（fail-fast），remote 模式跳过该预置要求。tis-solr 侧
`PluginAndCfgsSnapshot.synchronizTpisAndConfs` 同步补防呆：待更新插件全部下载失败时抛出
带根因提示的异常，不再拖到 PluginManager 初始化深处报误导性错误。

**存量集群处置**：集群运行中时 `startProcess` 在 `isFlinkRunning()` 早退不会重写 config.yaml，
已部署的 remote 集群需手工移除 config.yaml 中的 `-DnotFetchFromCenterRepository=true` 并重启，
或停集群后重跑部署流程。

## 约束与遗留
- 本模块 scala-maven-plugin 3.2.2 的 scala-compile-first 阶段无法解析 `record` 语法，
  deploy 包下的值对象使用普通 final class（ExecResult、SshConnParams）
- v2 遗留项：远端 dataDir 的 .tpi 自动同步、多节点 workers、SSH 连接配置独立成可复用 ParamsConfig
- 存量测试 TestCheckpointFactory 因 CKOn 类被无关提交删除而 testCompile 断（先天红，与本次无关）

## deploySupport 整合进 Standalone（2026-12-17 第三步）

`Standalone` 新增 `deploySupport` 属性（声明类型必须 ParamsConfig，候选经
`Standalone.descFilter` 收窄为 AIAssistSupport 族），发布 job 时若 `flinkCluster` 指向的服务
不可用则自动触发部署兜底：

- 候选两个：`DeploySupportOff`（off，零字段，不开启兜底）/ `StandaloneFlinkDeployingAIAssistSupport`
- `validateAll` 校验 deploySupport 的 host/port 与 flinkCluster 的 JobManager 地址一致（运行期
  兜底依赖该约定：部署完成后原地址即存活，原配置直接可用；createNewFlinkCluster 按 attrVals
  等值去重不会产生重复 FlinkCluster 配置）
- 运行期兜底挂在 `AbstractClusterType.deploy` 入口的 `beforeDeploy` 钩子（两条启动链路
  TISFlinkCDCStreamFactory / FlinkTaskNodeController 均汇聚于此）：`checkUseable` 失败且
  deploySupport 非 off → 调 `deploySupport.startProcess()`（无参重载，幂等）→ 继续原发布流程；
  off 时原样抛出 FLINK_INSTANCE_LOSS_OF_CONTACT，行为不变