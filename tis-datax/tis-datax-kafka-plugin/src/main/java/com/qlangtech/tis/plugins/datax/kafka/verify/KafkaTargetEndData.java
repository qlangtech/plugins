/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.qlangtech.tis.plugins.datax.kafka.verify;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.annotation.Public;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.util.ClassloaderUtils;
import com.qlangtech.tis.verify.CompareRequest;
import com.qlangtech.tis.verify.CompareResult;
import com.qlangtech.tis.verify.TargetEndData;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * incr verify kafka 比对通道（SPI {@link TargetEndData} 扩展实现，verifyType=kafka）：
 * 目标端 = kafka topic（debezium json——消息体带 op(c/u/d/r) + before/after 完整行镜像，
 * KafkaPipelineSink + TISSinkDebeziumJsonFormat 产出），无 SQL 查询能力。
 *
 * <p>以 TIS 插件形式部署于本 tpi（tis-datax-kafka-plugin，kafka 写入端插件同仓托管；
 * 扩展注册先例：EmbeddedDataXJobSubmit 同款 {@code @TISExtension} 机制），e2e runner 经
 * {@code TIS.get().getExtensionList} 按 verifyType 判据加载——端客户端依赖
 * （kafka-clients，本工程 pom 显式声明 + tpi manifest {@code Mask-Classes:
 * org.apache.kafka.} 隔离）随本插件自包含，runner classpath 不感知。
 *
 * <p>比对方式 = <b>重放</b>：{@link #init} 时打点各分区增量起点 endOffsets（调用方保证
 * 此刻 incr 管道已创建、源端 DML 未提交——位点之前的变更被 flink-cdc LATEST_OFFSET
 * 永久跳过，历史消息必须挡住），消费时逐条按 op 把 after upsert / before 移除到内存
 * Map&lt;pk,row&gt; 重放出目标终态，再与<b>入参传入的源端行集</b>（调用方经
 * SourceEndData 取数）按主键逐行比对。重放幂等、与消息顺序无关，规避 flink 消费延迟
 * 与乱序。groupId 每 run 唯一 + auto.offset.reset=none：位点完全由 seek 控制。
 *
 * <p>非线程安全（单 case 单实例轮询使用）；{@link #compare} 轮询调用增量消费新消息
 * （不重复读已读消息）。原 KafkaTopicComparator 逻辑迁入，源端 JDBC 取数职责
 * 已剥离（源行集来自入参）。
 */
@TISExtension()
@Public
public class KafkaTargetEndData extends TargetEndData {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaTargetEndData.class);

    public static final String VERIFY_TYPE_KAFKA = "kafka";

    // init cfg wire 契约键（与 e2e runner CaseRunner 同名常量配对，跨工程无法共享，
    // 键名变更即破坏性变更，见 TargetEndData.init javadoc）
    public static final String KEY_BOOTSTRAP_SERVERS = "bootstrapServers";
    public static final String KEY_TOPIC = "topic";
    public static final String KEY_PK_COL = "pkCol";

    /** 单次 poll 抽干上限（消息体小，防极端 backlog 卡轮询） */
    private static final int MAX_DRAIN_PER_POLL = 50000;
    /** 每行差异样本最多列出的列数（60+ 列全量会撑爆事件流，前 4 列足够定位形态问题） */
    private static final int MAX_DIFF_COL_SAMPLES = 4;
    /** 单次 poll 等待时长 */
    private static final long POLL_TIMEOUT_MS = 500;

    private KafkaConsumer<String, String> consumer;
    private Map<TopicPartition, Long> startOffsets;
    private String topic;
    private String pkCol;

    /** 重放状态：pk → 目标终态行（跨轮询持久，重复轮询不重复消费已读消息） */
    private final Map<String, Map<String, Object>> replayed = new LinkedHashMap<>();
    private long consumedCount = 0;
    private boolean seeked = false;

    @Override
    public String verifyType() {
        return VERIFY_TYPE_KAFKA;
    }

    /**
     * 通道初始化：校验 wire 契约配置 → 重置重放状态 → 打点增量起点（各分区当前
     * endOffsets）→ 建 consumer 并 assign 全部分区（seek 延迟到首轮 poll）。
     *
     * <p><b>时序契约</b>（见 {@link TargetEndData} javadoc）：必须在 incr 管道创建成功、
     * 源端 DML 提交之前调用——位点打点滞后会漏事件。
     */
    @Override
    public void init(JSONObject cfg) {
        String bootstrapServers = cfg.getString(KEY_BOOTSTRAP_SERVERS);
        this.topic = cfg.getString(KEY_TOPIC);
        String pkColCfg = cfg.getString(KEY_PK_COL);
        if (StringUtils.isEmpty(bootstrapServers) || StringUtils.isEmpty(topic)
                || StringUtils.isEmpty(pkColCfg)) {
            throw new IllegalStateException("kafka verify channel init requires " + KEY_BOOTSTRAP_SERVERS
                    + "/" + KEY_TOPIC + "/" + KEY_PK_COL
                    + " (incrVerify verifyType=kafka requires step5 writer fields.topic"
                    + " and kafka endpoint env.bootstrapServers)");
        }
        initReplayState(pkColCfg);
        this.startOffsets = snapshotOffsets(bootstrapServers, topic);
        this.consumer = createConsumer(bootstrapServers, topic);
        LOG.info("kafka verify channel initialized: topic={}, incr startOffsets snapshotted ({} partitions)",
                topic, startOffsets.size());
    }

    /**
     * 金丝雀观测：重放终态中 pk=probeKey 行的 probeCol 当前值（行/列不存在返回 null）。
     * probeTable 忽略——重放终态为整个 topic 的行集（消息型通道无表定位语义）。
     */
    @Override
    public String probeValue(String probeTable, String probeCol, String probeKey) {
        pollAndDrain();
        return probeReplayed(probeCol, probeKey);
    }

    @Override
    public CompareResult compare(List<Map<String, Object>> sourceRows, CompareRequest req) {
        pollAndDrain();
        return compareReplayed(sourceRows, req.getKeyCol());
    }

    @Override
    public void close() {
        if (consumer != null) {
            consumer.close();
            consumer = null;
        }
    }

    // ------------------------------------------------------------------
    // 以下为可测内核（不触碰 consumer / 网络，单测直接驱动）：

    /** 重置重放状态（单测直入：不起 broker，绕过 {@link #init}） */
    void initReplayState(String pkCol) {
        if (StringUtils.isEmpty(pkCol)) {
            throw new IllegalArgumentException("param pkCol can not be empty");
        }
        this.pkCol = pkCol;
        this.replayed.clear();
        this.consumedCount = 0;
        this.seeked = false;
    }

    /** 金丝雀观测内核（不消费新消息，单测直入）：重放终态中 pk=probeKey 行的 probeCol 当前值 */
    String probeReplayed(String probeCol, String probeKey) {
        Map<String, Object> row = replayed.get(probeKey);
        if (row == null) {
            return null;
        }
        Object val = probeCol != null ? row.get(probeCol) : null;
        return val == null ? null : String.valueOf(val);
    }

    /**
     * 消费新到达消息（从快照位点起）并重放出目标终态，与入参源端行集比对。
     * 每轮调用增量消费新消息（不重复读），结果与 CompareResult 同构
     * （passed/sourceRows/targetRows/diffRows/diffSamples），事件通道 assertJdbc 直接复用。
     */
    CompareResult compareReplayed(List<Map<String, Object>> srcRows, String comparePkCol) {
        CompareResult r = new CompareResult();
        r.sourceRows = srcRows.size();
        r.targetRows = replayed.size();
        if (srcRows.size() != replayed.size()) {
            r.diffRows = Math.abs(srcRows.size() - replayed.size());
            r.diffSamples.add(Map.of("key", "__rowcount__",
                    "source", String.valueOf(srcRows.size()),
                    "target(topic replay)", String.valueOf(replayed.size())));
        }
        // 按 pk 逐行比对
        Map<String, Map<String, Object>> srcByPk = new LinkedHashMap<>();
        for (Map<String, Object> row : srcRows) {
            srcByPk.put(String.valueOf(row.get(comparePkCol)), row);
        }
        int diff = 0;
        for (Map.Entry<String, Map<String, Object>> e : replayed.entrySet()) {
            Map<String, Object> srcRow = srcByPk.get(e.getKey());
            if (srcRow == null) {
                r.diffSamples.add(Map.of("key", e.getKey(), "diff", "replayed-only"));
                diff++;
            } else if (!rowEquals(srcRow, e.getValue())) {
                // 样本带列级差异详情（diffSamples 是 Map<String,String> 扁平契约，列详情
                // 以单字符串承载：col[src!=replay]，截前 MAX_DIFF_COL_SAMPLES 列）——
                // 20261230-150406 教训：只有 key 的 value-mismatch 无法定位形态问题
                List<Map<String, String>> colDiffs =
                        rowDiffColumns(srcRow, e.getValue(), MAX_DIFF_COL_SAMPLES);
                StringBuilder sb = new StringBuilder();
                for (Map<String, String> d : colDiffs) {
                    if (sb.length() > 0) {
                        sb.append("; ");
                    }
                    sb.append(d.get("col")).append("[src=").append(d.get("source"))
                            .append(" != replay=").append(d.get("replay")).append("]");
                }
                r.diffSamples.add(Map.of("key", e.getKey(), "diff", "value-mismatch",
                        "cols", sb.length() == 0 ? "(no common-col diff)" : sb.toString()));
                diff++;
            }
        }
        for (String pk : srcByPk.keySet()) {
            if (!replayed.containsKey(pk)) {
                r.diffSamples.add(Map.of("key", pk, "diff", "source-only"));
                diff++;
            }
        }
        r.diffRows = Math.max(r.diffRows, diff);
        r.passed = (r.diffRows == 0);
        LOG.info("kafka replay compare: consumed={}, replayed={}, sourceRows={}, passed={}, diffRows={}",
                consumedCount, replayed.size(), srcRows.size(), r.passed, r.diffRows);
        return r;
    }

    private void pollAndDrain() {
        if (consumer == null) {
            throw new IllegalStateException("kafka verify channel not initialized (init not called)");
        }
        if (!seeked) {
            startOffsets.forEach(consumer::seek);
            seeked = true;
        }
        int drained = 0;
        while (drained < MAX_DRAIN_PER_POLL) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(POLL_TIMEOUT_MS));
            if (records.isEmpty()) {
                break;
            }
            for (ConsumerRecord<String, String> rec : records) {
                applyRecord(rec.value());
                drained++;
                consumedCount++;
            }
        }
    }

    /**
     * 按 debezium json 语义重放：op=c/u/r → upsert after；op=d → 移除 before 主键。
     * after/before 的值统一 String 化（与源端 RowNormalizer 的输出形态对齐）。
     */
    void applyRecord(String value) {
        if (value == null || value.isEmpty()) {
            return;
        }
        JSONObject msg;
        try {
            msg = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("skip non-json message (len={}): {}", value.length(), e.getMessage());
            return;
        }
        String op = msg.getString("op");
        JSONObject after = msg.getJSONObject("after");
        JSONObject before = msg.getJSONObject("before");
        if (op == null) {
            LOG.warn("skip message without op field");
            return;
        }
        switch (op) {
            case "c":
            case "u":
            case "r": {
                if (after == null) {
                    return;
                }
                Map<String, Object> row = new LinkedHashMap<>();
                for (String col : after.keySet()) {
                    row.put(col, String.valueOf(after.get(col)));
                }
                String pk = String.valueOf(after.get(pkCol));
                if ("null".equals(pk)) {
                    return;
                }
                replayed.put(pk, row);
                break;
            }
            case "d": {
                if (before == null) {
                    return;
                }
                replayed.remove(String.valueOf(before.get(pkCol)));
                break;
            }
            default:
                LOG.warn("unknown debezium op: {}", op);
        }
    }

    /**
     * 值相等判定（两侧均 String 化后再比，规避类型表示差异）。
     *
     * <p>源端值经 e2e RowNormalizer 归一（bit/blob/geometry→小写 hex、decimal 去尾零、
     * float/double 格式化 %.3f、datetime 截秒、json 语义归一），而 debezium-json 的
     * 序列化形态与之天然不同（20261230-144429 实证 8 行全 value-mismatch）：
     * <ul>
     *   <li>二进制族（file_uuid、bit_c、4 个 blob 列、8 个空间列）：debezium 下发 base64，源端 hex——
     *       base64 解码→hex 逐字节全等（file_uuid/point_c 实测）；BIT 列两者是同一整数的
     *       不同渲染宽度（mysql 最小宽度 hex vs debezium 定宽 big-endian，0x40×7 vs
     *       0x04×8 数值相等实测），须回退整型比对；</li>
     *   <li>数值族：无符号整型在 flink 管道序列化成科学计数法（medium_un_c 16000000→
     *       "1.6E+7"）；decimal 尾零差异；</li>
     *   <li>float/double：源端按比对契约截到 3 位小数（"404.444"），debezium 带全精度
     *       （"404.4443"）——按源端字符串 scale 舍入目标值比对；</li>
     *   <li>json：MySQL 输出带冒号后空格 vs debezium 紧凑串（已知案底）。</li>
     * </ul>
     * 桥接只在原始串不等时逐级尝试，类型不可知 + 逐级回退：
     * <ol>
     *   <li>布尔桥接："0"/"1" vs "true"/"false"（BIT(1)/TINYINT(1)/BOOLEAN 形态差）；</li>
     *   <li>数值桥接：两侧均可解析为 BigDecimal → 目标值按【源端串的 scale】舍入后比对
     *       （源端渲染精度就是比对契约：double 3 位、decimal 全精度、整型 0 位——真差异如
     *       decimal 123.4567 vs 123.4568 在源端全精度下仍会被正确判不等）；</li>
     *   <li>二进制桥接：目标值合法 base64 → 解码字节 hex 与源端 hex 比对（字节级全等，
     *       覆盖 file_uuid/blob/geometry），不等再回退整型比对（BIT 渲染宽度差异）；</li>
     *   <li>JSON 桥接：两侧均可解析 → 排序键规范化序列化后比对。</li>
     * </ol>
     */
    private boolean rowEquals(Map<String, Object> src, Map<String, Object> replayedRow) {
        return rowDiffColumns(src, replayedRow, Integer.MAX_VALUE).isEmpty();
    }

    /**
     * 逐列比对，收集经形态桥接仍判不等的列（{col, source, replay}）。
     * limit 控制截断：行判定用 Integer.MAX_VALUE（全列扫描），事件样本用 {@link #MAX_DIFF_COL_SAMPLES}。
     */
    private List<Map<String, String>> rowDiffColumns(Map<String, Object> src,
                                                     Map<String, Object> replayedRow, int limit) {
        List<Map<String, String>> diffs = new ArrayList<>();
        for (Map.Entry<String, Object> e : src.entrySet()) {
            String col = e.getKey();
            Object replayRaw = replayedRow.get(col);
            if (replayRaw == null) {
                // topic 消息缺列（列裁剪场景）：宽松跳过——比对以双方共有列为准
                continue;
            }
            String srcVal = String.valueOf(e.getValue());
            String replayVal = String.valueOf(replayRaw);
            if (!srcVal.equals(replayVal)
                    && !booleanBridgedEquals(srcVal, replayVal)
                    && !numericBridgedEquals(srcVal, replayVal)
                    && !binaryBridgedEquals(srcVal, replayVal)
                    && !jsonBridgedEquals(srcVal, replayVal)) {
                Map<String, String> d = new LinkedHashMap<>();
                d.put("col", col);
                d.put("source", abbreviate(srcVal));
                d.put("replay", abbreviate(replayVal));
                diffs.add(d);
                if (diffs.size() >= limit) {
                    break;
                }
            }
        }
        return diffs;
    }

    /** 样本值截断（base64/geometry 值动辄几百字符，截 64 字符保事件流可读） */
    private static String abbreviate(String v) {
        return v.length() > 64 ? v.substring(0, 64) + "...(len=" + v.length() + ")" : v;
    }

    /**
     * 布尔桥接：BIT(1)/TINYINT(1)/BOOLEAN 列源端归一为 "0"/"1"（RowNormalizer
     * normalizeBit/normalizeIntegral 口径），debezium json 下发 true/false——
     * 20261230-150406 实证该形态差未被既有四段桥接覆盖（bit1_c/tiny1_c/boolean_c）。
     * 两侧均可解释为布尔语义（"0"/"1"/"true"/"false"）且等值即通过。
     */
    static boolean booleanBridgedEquals(String srcVal, String replayVal) {
        Boolean src = asBoolean(srcVal);
        return src != null && src.equals(asBoolean(replayVal));
    }

    private static Boolean asBoolean(String val) {
        val = val.trim();
        if ("1".equals(val) || "true".equalsIgnoreCase(val)) {
            return Boolean.TRUE;
        }
        if ("0".equals(val) || "false".equalsIgnoreCase(val)) {
            return Boolean.FALSE;
        }
        return null;
    }

    /**
     * 数值桥接：两侧均可解析为 BigDecimal 时，目标值按源端串的 scale 舍入（HALF_UP，
     * 与源端 String.format("%.<scale>f") 同舍入语义）后数值比对。
     * 注意源端 hex 串（如 bit_c "404040404040404"）也是合法十进制数，本桥接对它
     * 无副作用——目标端 bit 值非数值形态，不会误入本桥接；真数值差异在源端全精度
     * scale 下（decimal）无法通过舍入掩盖。
     */
    static boolean numericBridgedEquals(String srcVal, String replayVal) {
        try {
            BigDecimal src = new BigDecimal(srcVal.trim());
            BigDecimal replay = new BigDecimal(replayVal.trim());
            if (src.scale() <= 0) {
                // 源端整型形态（含 hex 串的数字巧合）：全值精确比对（toPlainString 消除科学计数法）
                return src.compareTo(replay) == 0;
            }
            BigDecimal replayRounded = replay.setScale(src.scale(), RoundingMode.HALF_UP);
            return src.compareTo(replayRounded) == 0;
        } catch (NumberFormatException ex) {
            return false;
        }
    }

    /**
     * 二进制桥接：目标值为合法 base64 时解码为字节，
     * <ol>
     *   <li>hex 与源端 hex 比对（字节级全等，file_uuid/blob/geometry 走这条）；</li>
     *   <li>不等再回退整型比对——BIT 列 mysql 返回最小宽度 hex、debezium 返回定宽
     *       big-endian 字节（20261230-144429 实测 0x40×7 vs 0x04×8 同值），
     *       两侧按无符号大端整型解释后相等即同值。</li>
     * </ol>
     */
    static boolean binaryBridgedEquals(String srcVal, String replayVal) {
        byte[] bytes = tryDecodeBase64(replayVal);
        if (bytes == null) {
            return false;
        }
        String src = srcVal.trim().toLowerCase();
        if (!isHexString(src)) {
            return false;
        }
        if (hex(bytes).equals(src)) {
            return true;
        }
        // BIT 渲染宽度差异回退：整型比对。注意源端 BIT 的 hex 是 mysql 数值转 hex 去前导零
        // 形态，可能为奇数长度（20261230-144429 实测 15 字符），BigInteger 按位解析无此约束
        return new BigDecimal(new java.math.BigInteger(1, bytes))
                .compareTo(new BigDecimal(new java.math.BigInteger(src, 16))) == 0;
    }

    /** JSON 桥接：两侧均可解析为 JSON 对象/数组时，排序键规范化序列化后比对（json 空白/键序差异收口） */
    static boolean jsonBridgedEquals(String srcVal, String replayVal) {
        try {
            Object src = JSON.parse(srcVal);
            Object replay = JSON.parse(replayVal);
            if (src instanceof JSONObject && replay instanceof JSONObject) {
                // SerializeConfig sortedFieldMap 无法直接用；用 TreeMap 递归规范化
                return normalizeJson(src).equals(normalizeJson(replay));
            }
            if (src instanceof com.alibaba.fastjson.JSONArray && replay instanceof com.alibaba.fastjson.JSONArray) {
                return normalizeJson(src).equals(normalizeJson(replay));
            }
            return false;
        } catch (Exception ex) {
            return false;
        }
    }

    /** JSON 规范化：递归排序键后序列化（json_c 空白与键序差异收口） */
    private static String normalizeJson(Object json) {
        if (json instanceof JSONObject obj) {
            TreeMap<String, Object> sorted = new TreeMap<>();
            for (Map.Entry<String, Object> e : obj.entrySet()) {
                sorted.put(e.getKey(), normalizeJson(e.getValue()));
            }
            return JSON.toJSONString(sorted);
        }
        if (json instanceof List<?> list) {
            List<Object> normed = new ArrayList<>(list.size());
            for (Object item : list) {
                normed.add(normalizeJson(item));
            }
            return JSON.toJSONString(normed);
        }
        return String.valueOf(json);
    }

    private static byte[] tryDecodeBase64(String val) {
        if (val == null || val.length() < 4) {
            return null;
        }
        try {
            return Base64.getDecoder().decode(val.trim());
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    /** hex 字符集判定（长度可为奇数——BIT 列 mysql HEX() 数值形态去前导零） */
    private static boolean isHexString(String val) {
        if (val.isEmpty()) {
            return false;
        }
        for (int i = 0; i < val.length(); i++) {
            char c = val.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                return false;
            }
        }
        return true;
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    private KafkaConsumer<String, String> createConsumer(String bootstrapServers, String topic) {
        try {
            // TCCL 自治（20261230-132905/134253 实证）：kafka client 的 ConfigDef.parseType
            // 用 Utils.getContextOrKafkaClassLoader()（TCCL 优先）反射实例化
            // key/value.deserializer，插件宿主线程（e2e executor/console）的 TCCL 无
            // kafka-clients → 不切则报 "StringDeserializer could not be found"。
            // 插件实现自治切换，不依赖宿主 TCCL 管理；poll/close 阶段类已加载、
            // 无构造期反射解析，无需包裹。
            return ClassloaderUtils.processByResetThreadClassloader(KafkaTargetEndData.class, () -> {
                Properties props = new Properties();
                props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
                // groupId 每 run 唯一 + auto.offset.reset=none：位点完全由 seek 控制，杜绝自动重置误读
                props.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-incr-verify-" + System.currentTimeMillis());
                props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
                props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
                props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
                List<TopicPartition> parts = new ArrayList<>();
                consumer.partitionsFor(topic).forEach(pi -> parts.add(new TopicPartition(topic, pi.partition())));
                consumer.assign(parts);
                return consumer;
            });
        } catch (Exception e) {
            throw new IllegalStateException("create kafka consumer fail", e);
        }
    }

    /**
     * 打点增量起点：各分区当前 endOffsets（incr 管道创建成功、源端 DML 之前调用）。
     * KafkaConsumer 构造期 TCCL 自治包裹（机制见 {@link #createConsumer}）。
     */
    private static Map<TopicPartition, Long> snapshotOffsets(String bootstrapServers, String topic) {
        try {
            return ClassloaderUtils.processByResetThreadClassloader(KafkaTargetEndData.class, () -> {
                Properties props = new Properties();
                props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
                props.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-offset-snap-" + System.currentTimeMillis());
                props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                try (KafkaConsumer<String, String> c = new KafkaConsumer<>(props)) {
                    List<TopicPartition> parts = new ArrayList<>();
                    c.partitionsFor(topic).forEach(pi -> parts.add(new TopicPartition(topic, pi.partition())));
                    Map<TopicPartition, Long> ends = c.endOffsets(parts);
                    return new HashMap<>(ends);
                }
            });
        } catch (Exception e) {
            throw new IllegalStateException("snapshot kafka endOffsets fail", e);
        }
    }
}
