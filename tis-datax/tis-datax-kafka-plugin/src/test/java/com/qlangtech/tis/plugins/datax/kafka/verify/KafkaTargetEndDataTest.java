package com.qlangtech.tis.plugins.datax.kafka.verify;

import com.alibaba.fastjson.JSON;
import com.qlangtech.tis.verify.CompareRequest;
import com.qlangtech.tis.verify.CompareResult;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * {@link KafkaTargetEndData} 重放比对内核单测（纯内存，不起 broker）：
 * 经 {@code initReplayState} 绕过 {@code init}（init 需真实 kafka 端点），
 * 直驱 {@code applyRecord}/{@code compareReplayed}/{@code probeValue}。
 * broker 依赖的端到端行为由 e2e runner 的 mysql2kafka case 覆盖。
 */
public class KafkaTargetEndDataTest {

    private static final String PK = "id";
    private KafkaTargetEndData verifier;

    @Before
    public void setUp() {
        verifier = new KafkaTargetEndData();
        verifier.initReplayState(PK);
    }

    private static Map<String, Object> row(Object id, Object name) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put(PK, String.valueOf(id));
        r.put("name", String.valueOf(name));
        return r;
    }

    private static String debezium(String op, Map<String, Object> before, Map<String, Object> after) {
        StringBuilder sb = new StringBuilder("{");
        sb.append("\"op\":\"").append(op).append("\"");
        if (before != null) {
            sb.append(",\"before\":").append(JSON.toJSONString(before));
        }
        if (after != null) {
            sb.append(",\"after\":").append(JSON.toJSONString(after));
        }
        sb.append("}");
        return sb.toString();
    }

    @Test
    public void upsertAndDeleteReplayBuildsTerminalState() {
        verifier.applyRecord(debezium("r", null, row(1, "a")));
        verifier.applyRecord(debezium("c", null, row(2, "b")));
        verifier.applyRecord(debezium("u", null, row(2, "b2"))); // 同键 upsert 覆盖（终态语义）
        verifier.applyRecord(debezium("d", row(1, "a"), null));  // delete 移除 before 主键
        CompareResult r = verifier.compareReplayed(
                new ArrayList<>(Arrays.asList(row(2, "b2"))), PK);
        assertTrue(r.passed);
        assertEquals(1, r.sourceRows);
        assertEquals(1, r.targetRows);
        assertEquals(0, r.diffRows);
    }

    @Test
    public void junkMessagesAreSkipped() {
        verifier.applyRecord(null);
        verifier.applyRecord("");
        verifier.applyRecord("not-json{{{");
        verifier.applyRecord("{\"foo\":\"no-op-field\"}");
        verifier.applyRecord("{\"op\":\"x\"}");                                      // 未知 op
        verifier.applyRecord(debezium("c", null, null));                             // after 缺失
        verifier.applyRecord(debezium("d", null, null));                             // before 缺失
        verifier.applyRecord("{\"op\":\"c\",\"after\":{\"id\":null,\"name\":\"x\"}}"); // pk null
        assertTrue(verifier.compareReplayed(new ArrayList<>(), PK).passed);
    }

    @Test
    public void compareDetectsRowcountAndMissingAndMismatch() {
        verifier.applyRecord(debezium("r", null, row(1, "a")));
        verifier.applyRecord(debezium("r", null, row(3, "c"))); // 源端没有 → replayed-only
        List<Map<String, Object>> source = Arrays.asList(row(1, "MISMATCH"), row(2, "b"));
        CompareResult r = verifier.compareReplayed(new ArrayList<>(source), PK);
        assertFalse(r.passed);
        assertEquals(3, r.diffRows);
        assertTrue(r.diffSamples.stream().anyMatch(s -> "replayed-only".equals(s.get("diff"))));
        assertTrue(r.diffSamples.stream().anyMatch(s -> "source-only".equals(s.get("diff"))));
        assertTrue(r.diffSamples.stream().anyMatch(s -> "value-mismatch".equals(s.get("diff"))));
    }

    @Test
    public void missingColumnInTopicMessageIsTolerated() {
        // 列裁剪场景：topic 消息缺 name 列，宽松以双方共有列比对
        verifier.applyRecord("{\"op\":\"r\",\"after\":{\"id\":\"1\"}}");
        assertTrue(verifier.compareReplayed(new ArrayList<>(Arrays.asList(row(1, "a"))), PK).passed);
    }

    /** 20261230-150406 教训：value-mismatch 样本必须带列级差异详情（cols 单字符串） */
    @Test
    public void mismatchSampleCarriesColumnDetail() {
        verifier.applyRecord(debezium("r", null, row(1, "topic-value")));
        List<Map<String, Object>> source = new ArrayList<>(Arrays.asList(row(1, "mysql-value")));
        CompareResult r = verifier.compareReplayed(source, PK);
        assertFalse(r.passed);
        Map<String, String> sample = r.diffSamples.stream()
                .filter(s -> "value-mismatch".equals(s.get("diff"))).findFirst()
                .orElseThrow(() -> new AssertionError("value-mismatch sample missing"));
        assertEquals("1", sample.get("key"));
        String cols = sample.get("cols");
        assertTrue(cols.contains("name"));
        assertTrue(cols.contains("mysql-value"));
        assertTrue(cols.contains("topic-value"));
    }

    @Test
    public void probeValueReadsReplayedRow() {
        verifier.applyRecord(debezium("r", null, row(7, "canary-777")));
        assertEquals("canary-777", verifier.probeReplayed("name", "7"));
        assertNull(verifier.probeReplayed("name", "not-exist"));
        assertNull(verifier.probeReplayed("not_exist_col", "7"));
    }

    @Test
    public void emptyPkColRejected() {
        try {
            new KafkaTargetEndData().initReplayState("");
            fail("pkCol 为空必须拒绝");
        } catch (IllegalArgumentException expect) {
            // expected
        }
    }

    @Test
    public void compareBeforeInitFailsFast() {
        try {
            new KafkaTargetEndData().compare(new ArrayList<>(), CompareRequest.of(PK));
            fail("未 init 必须 fail-fast");
        } catch (IllegalStateException expect) {
            // expected
        }
    }

    // ------------------------------------------------------------------
    // 值形态桥接（20261230-144429 实测形态，防回归）

    /** BIT(1)/TINYINT(1) 源端 "0"/"1" vs debezium true/false（20261230-150406 漏网形态） */
    @Test
    public void booleanBridgeMatchesZeroOneVsTrueFalse() {
        assertTrue(KafkaTargetEndData.booleanBridgedEquals("0", "false"));
        assertTrue(KafkaTargetEndData.booleanBridgedEquals("1", "true"));
        assertTrue(KafkaTargetEndData.booleanBridgedEquals("true", "1"));
        assertFalse(KafkaTargetEndData.booleanBridgedEquals("0", "true"));
        // 非布尔形态不进桥接
        assertFalse(KafkaTargetEndData.booleanBridgedEquals("2", "true"));
        assertFalse(KafkaTargetEndData.booleanBridgedEquals("abc", "true"));
    }

    /** 科学计数法 vs 整型（medium_un_c 16000000 → "1.6E+7"） */
    @Test
    public void numericBridgeMatchesScientificNotation() {
        assertTrue(KafkaTargetEndData.numericBridgedEquals("16000000", "1.6E+7"));
        assertTrue(KafkaTargetEndData.numericBridgedEquals("1", "1.0"));
        // 源端 float/double 截 3 位契约：目标端全精度按源端 scale 舍入后比对
        assertTrue(KafkaTargetEndData.numericBridgedEquals("404.444", "404.4443"));
        // decimal 全精度下真差异不可掩盖
        assertFalse(KafkaTargetEndData.numericBridgedEquals("123.4567", "123.4568"));
        // 非数值形态不进桥接
        assertFalse(KafkaTargetEndData.numericBridgedEquals("abc", "1.6E+7"));
    }

    /** base64 → hex 字节级全等（file_uuid 实测）+ BIT 渲染宽度差异整型回退 */
    @Test
    public void binaryBridgeMatchesBase64ToHexAndBitWidth() {
        // file_uuid：base64 解码→hex 与源端 hex 逐字节全等
        assertTrue(KafkaTargetEndData.binaryBridgedEquals(
                "651aed08390f4893b2f136923e7b7400", "ZRrtCDkPSJOy8TaSPnt0AA=="));
        // BIT(56)：mysql 最小宽度 hex 0x40×7 vs debezium 定宽 big-endian 0x04×8 —— 同值不同渲染宽度
        assertTrue(KafkaTargetEndData.binaryBridgedEquals("404040404040404", "BAQEBAQEBAQ="));
        // 真差异：数值不等
        assertFalse(KafkaTargetEndData.binaryBridgedEquals("404040404040405", "BAQEBAQEBAQ="));
        // 非法 base64 / 非 hex 形态不进桥接
        assertFalse(KafkaTargetEndData.binaryBridgedEquals("651aed08", "not-base64!!"));
        assertFalse(KafkaTargetEndData.binaryBridgedEquals("plain-text", "ZRrtCDkPSJOy8TaSPnt0AA=="));
    }

    /** json 空白/键序差异收口（MySQL 带冒号后空格 vs debezium 紧凑串） */
    @Test
    public void jsonBridgeMatchesWhitespaceAndKeyOrder() {
        assertTrue(KafkaTargetEndData.jsonBridgedEquals("{\"key1\": \"value1\"}", "{\"key1\":\"value1\"}"));
        assertTrue(KafkaTargetEndData.jsonBridgedEquals("{\"a\":1,\"b\":2}", "{\"b\":2,\"a\":1}"));
        // 语义真差异不可收口
        assertFalse(KafkaTargetEndData.jsonBridgedEquals("{\"key1\": \"value1\"}", "{\"key1\":\"other\"}"));
        // 两侧非 JSON 不进桥接
        assertFalse(KafkaTargetEndData.jsonBridgedEquals("plain", "plain2"));
    }

    /**
     * 数值/JSON 桥接对相等形式仍为真。二进制桥接不在此列：raw 相等时 rowEquals 已短路，
     * 桥接只在原始串不等时被调用，其自身对 hex-on-hex 相等输入返回 false 是正确行为。
     */
    @Test
    public void bridgingShortCircuitsOnExactEquality() {
        assertTrue(KafkaTargetEndData.numericBridgedEquals("16000000", "16000000"));
        assertTrue(KafkaTargetEndData.jsonBridgedEquals("{\"a\":1}", "{\"a\":1}"));
    }
}
