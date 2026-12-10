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
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology.impl.infer.validation;

import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyLinker;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.impl.infer.InferenceParse;
import com.qlangtech.tis.plugin.ontology.impl.linker.RelationshipTypeObjectTypeForeignKeys;
import com.qlangtech.tis.plugin.ontology.impl.objtype.DataSourceBinding;
import com.qlangtech.tis.plugin.ds.DataSourceFactory;
import com.qlangtech.tis.plugin.ds.IDBReservedKeys;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Linker 候选数据验证编排器 —— issue tis#519。
 *
 * <p>对 LLM 推断出的 {@link RelationshipTypeObjectTypeForeignKeys} 候选执行
 * 只读数据探针（distinct 值采样 → containment 比对 → trial join），产出
 * 三档判定写入 {@link InferenceParse}：
 * <ul>
 *   <li><b>CONFIRMED</b>：值包含 + 试 join 均通过；</li>
 *   <li><b>WEAK</b>：数据证据不足（containment 不达标 / join 空集且非空表 /
 *       coincidence guard 降级）——可疑信号，review 时重点人工关注；</li>
 *   <li><b>SKIPPED</b>：验证不了（未绑 JDBC / 空表 / 超时 / 探针异常）——
 *       <b>不构成负面证据</b>，LLM 原判断原样保留。</li>
 * </ul>
 *
 * <p>任何探针失败都不抛出（{@link #validateAll} 永不 throw），对齐 auto-ontology
 * {@code PREVENT_SEMANTIC_FK_DB_QUERIES} 的优雅降级哲学：验证环节的故障绝不阻塞向导。
 *
 * <p>昂贵探针最小化：trial join 仅在 containment 通过后才执行；同一 OT 列的采样
 * 结果在 validator 实例内缓存（同一 OT 的多个候选共享）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 * @see <a href="https://github.com/NVIDIA/auto-ontology">NVIDIA auto-ontology</a>
 */
public class LinkerDataValidator {

    private static final Logger logger = LoggerFactory.getLogger(LinkerDataValidator.class);

    /**
     * 探针语句超时（秒）。超时判 SKIPPED——探针中断≠验证失败。
     */
    static final int PROBE_TIMEOUT_SECONDS = 5;

    private final String ontologyDomain;
    private final ValidationConfig config;
    private final MeaningJudge meaningJudge;
    /**
     * OT 加载函数（可被测试注入替换）
     */
    private Function<String, OntologyObjectType> otLoader;

    /**
     * 采样缓存：key = otName + '|' + colName —— 同一 OT 列的多个候选共享采样。
     * 值为 null 表示「已采样且为空」（缓存空结果，避免重复探针）。
     */
    private final Map<String, List<Object>> sampleCache = new ConcurrentHashMap<>();
    /**
     * OT detail 缓存。
     */
    private final Map<String, OntologyObjectType> otCache = new ConcurrentHashMap<>();

    public LinkerDataValidator(String ontologyDomain, ValidationConfig config, MeaningJudge meaningJudge) {
        this.ontologyDomain = Objects.requireNonNull(ontologyDomain, "ontologyDomain can not be null");
        this.config = Objects.requireNonNull(config, "config can not be null");
        this.meaningJudge = Objects.requireNonNull(meaningJudge, "meaningJudge can not be null");
        this.otLoader = (name) -> Ontology.loadObjectTypeDetail(ontologyDomain, name);
    }

    /**
     * 验证一批 Linker 候选中尚无判定者；就地写回 {@link InferenceParse}，永不抛出。
     *
     * @param linkers  InferenceParse 候选
     * @param linkerOf parse → 推断出的 OntologyLinker 实例
     */
    public void validateAll(List<InferenceParse> linkers, Function<InferenceParse, ?> linkerOf) {
        Objects.requireNonNull(linkerOf, "linkerOf can not be null");
        for (InferenceParse parse : linkers) {
            if (parse.getVerdict() != null) {
                continue;
            }
            try {
                Object linker = linkerOf.apply(parse);
                if (!(linker instanceof OntologyLinker ontologyLinker)) {
                    continue;
                    // 非 Linker 候选（本方法只应被 Linker batch 调用）——跳过
                }
                VerdictResult result = validateLinker(ontologyLinker);
                parse.setValidationResult(result.verdict(), result.containmentRatio(),
                        result.joinRowFound(), result.reason());
            } catch (Exception e) {
                logger.warn("validateAll: candidate validation failed, id:{}, name:{} — treat as SKIPPED",
                        parse.getId(), parse.getName(), e);
                parse.setValidationResult(InferenceParse.ValidationVerdict.Skipped, null, null,
                        "校验过程异常:" + e.getMessage());
            }
        }
    }

    /**
     * 单候选验证主流程（包可见供测试）。
     */
    VerdictResult validateLinker(OntologyLinker linker) {
        if (!(linker.getLinkResourcesStep() instanceof RelationshipTypeObjectTypeForeignKeys fkLinker)) {
            // JoinTable / BackingObjectType 两跳关系 v1 不验证
            return VerdictResult.skipped(null, null, "不支持的Linker类型(仅支持单FK关系)");
        }
        Pair<PhysicalEnd, PhysicalEnd> ends = resolvePhysical(fkLinker);
        if (ends == null) {
            return VerdictResult.skipped(null, null, "对象类型未绑定JDBC数据源");
        }
        PhysicalEnd fkSide = ends.getLeft();
        PhysicalEnd keySide = ends.getRight();

        List<Object> fkSample = sample(fkSide);
        List<Object> keySample = sample(keySide);
        if (fkSample.isEmpty() || keySample.isEmpty()) {
            // 空表 join 出空集不是负面信号——无数据即无证据
            return VerdictResult.skipped(null, null, "无数据样本，跳过校验");
        }

        Double containment = ContainmentCheck.containment(fkSample, keySample, ContainmentCheck.SAMPLE_LIMIT);
        if (containment == null) {
            return VerdictResult.skipped(null, null, "两侧值不可比较");
        }
        if (containment < ContainmentCheck.MIN_CONTAINMENT) {
            return VerdictResult.weak(containment, null,
                    String.format("值包含率%.0f%%低于阈值", containment * 100));
        }

        if (!StringUtils.equals(fkSide.dbName(), keySide.dbName())) {
            // 跨数据源无法 trial join——保守降级而非确认
            return VerdictResult.weak(containment, null, "两侧绑定不同数据源，仅值包含证据");
        }

        Boolean joinRowFound = trialJoin(fkSide, keySide);
        if (joinRowFound == null) {
            return VerdictResult.skipped(containment, null, "连接校验超时或失败");
        }
        if (!joinRowFound) {
            return VerdictResult.weak(containment, false, "连接查询无匹配行");
        }

        // coincidence guard：key 稠密 + 列名无共享词 → 值域证据可能是巧合
        Boolean denseKey = DenseKeyCheck.isDenseKey(fkSample, keySample);
        boolean suspicious = Boolean.TRUE.equals(denseKey)
                && !NameWordCheck.namesShareAWord(fkSide.colName(), keySide.colName(), keySide.tableName());
        if (suspicious) {
            if (config.llmCoincidenceJudge()) {
                Pair<Boolean, String> judged = meaningJudge.judge(
                        fkSide.tableName(), fkSide.colName(), fkSide.description(),
                        keySide.tableName(), keySide.colName(), keySide.description());
                if (Boolean.TRUE.equals(judged.getLeft())) {
                    return VerdictResult.confirmed(containment, true, "值包含+连接校验通过，LLM语义判定确认");
                }
                return VerdictResult.weak(containment, true, "疑似巧合值命中:" + judged.getRight());
            }
            return VerdictResult.weak(containment, true, "疑似巧合值命中(key列稠密且列名无关联)");
        }
        return VerdictResult.confirmed(containment, true, "值包含+连接校验均通过");
    }

    // -----------------------------------------------------------------------------------
    // physical resolution
    // -----------------------------------------------------------------------------------

    /**
     * 解析左右两侧的物理位置（库 / 表 / 列 / 列描述）。任一侧不可解析返回 null。
     */
    private Pair<PhysicalEnd, PhysicalEnd> resolvePhysical(RelationshipTypeObjectTypeForeignKeys fkLinker) {
        PhysicalEnd left = resolveEnd(fkLinker.left.objectType, fkLinker.left.targetField);
        PhysicalEnd right = resolveEnd(fkLinker.right.objectType, fkLinker.right.targetField);
        if (left == null || right == null) {
            return null;
        }
        // left 是事实表（FK 持有方），right 是维表（key 方）
        return Pair.of(left, right);
    }

    private PhysicalEnd resolveEnd(String otName, String targetField) {
        OntologyObjectType ot = loadOT(otName);
        if (ot == null) {
            return null;
        }
        try {
            if (!(ot.getDataSourceBinding() instanceof DataSourceBinding binding) || !binding.hasBound()) {
                return null;
            }
            DataSourceFactory ds = binding.getDataSource();
            if (ds == null) {
                return null;
            }
            String tableName = binding.resolvePhysicalTableName(otName);
            String desc = ot.getCols().stream()
                    .filter((col) -> StringUtils.equals(col.getName(), targetField))
                    .map(OntologyProperty::getDescription)
                    .filter(StringUtils::isNotBlank)
                    .findFirst().orElse(null);
            return new PhysicalEnd(ds, binding.dbName, tableName, targetField, desc);
        } catch (Exception e) {
            logger.warn("resolveEnd failed, ot:{}, field:{}", otName, targetField, e);
            return null;
        }
    }

    private OntologyObjectType loadOT(String otName) {
        return otCache.computeIfAbsent(otName, (name) -> {
            try {
                return this.otLoader.apply(name);
            } catch (Exception e) {
                logger.warn("loadObjectTypeDetail failed, domain:{}, ot:{}", ontologyDomain, name, e);
                return null;
            }
        });
    }

    /**
     * OT 加载接缝（包可见，供测试注入假 loader——{@code Ontology.loadObjectTypeDetail}
     * 是静态方法无法打桩）。缺省走真实加载。
     */
    void setOtLoader(Function<String, OntologyObjectType> otLoader) {
        this.otLoader = otLoader;
    }

    // -----------------------------------------------------------------------------------
    // probes
    // -----------------------------------------------------------------------------------

    /**
     * 采样列的升序 distinct 值（带实例内缓存，含空结果缓存）。失败返回空列表（= 无证据）。
     */
    private List<Object> sample(PhysicalEnd end) {
        return sampleCache.computeIfAbsent(end.cacheKey(), (key) -> {
            try {
                String sql = "select distinct " + end.ds().getEscapedEntity(end.colName())
                        + " from " + end.ds().getEscapedEntity(end.tableName())
                        + " order by " + end.ds().getEscapedEntity(end.colName());
                List<Object> sampled = execProbe(end.ds(), sql, (ps) -> ps.setMaxRows(ContainmentCheck.SAMPLE_LIMIT),
                        (rs) -> {
                            List<Object> vals = new java.util.ArrayList<>();
                            while (vals.size() < ContainmentCheck.SAMPLE_LIMIT && rs.next()) {
                                vals.add(rs.getObject(1));
                            }
                            return vals;
                        });
                return sampled;
            } catch (Exception e) {
                logger.warn("sample probe failed, {}.{}: {}", end.tableName(), end.colName(), e.getMessage());
                return new java.util.ArrayList<>();
            }
        });
    }

    /**
     * 试 join：返回 true（有匹配行）/ false（空集，两侧均非空表）/ null（超时或异常）。
     */
    private Boolean trialJoin(PhysicalEnd fkSide, PhysicalEnd keySide) {
        try {
            String sql = "select 1 from " + fkSide.ds().getEscapedEntity(fkSide.tableName()) + " s join "
                    + keySide.ds().getEscapedEntity(keySide.tableName()) + " t on s."
                    + fkSide.ds().getEscapedEntity(fkSide.colName()) + " = t."
                    + keySide.ds().getEscapedEntity(keySide.colName());
            Boolean found = execProbe(fkSide.ds(), sql, (ps) -> ps.setMaxRows(1), (rs) -> rs.next());
            return Boolean.TRUE.equals(found);
        } catch (SQLException e) {
            String msg = StringUtils.defaultString(e.getMessage()).toLowerCase();
            if (msg.contains("timeout") || msg.contains("timed out")) {
                logger.warn("trial join timed out, {}.{} -> {}.{}",
                        fkSide.tableName(), fkSide.colName(), keySide.tableName(), keySide.colName());
            } else {
                logger.warn("trial join failed, {}.{} -> {}.{}: {}",
                        fkSide.tableName(), fkSide.colName(), keySide.tableName(), keySide.colName(), e.getMessage());
            }
            return null;
        } catch (Exception e) {
            logger.warn("trial join failed, {}.{} -> {}.{}: {}",
                    fkSide.tableName(), fkSide.colName(), keySide.tableName(), keySide.colName(), e.getMessage());
            return null;
        }
    }

    /**
     * 只读探针统一执行路径：PreparedStatement（避免 {@code conn.query} 的
     * {@code JDBCConnection.class} 全局锁）+ 自设超时。异常原样抛出由调用方分类。
     */
    private <T> T execProbe(DataSourceFactory ds, String sql, ProbeConfigurer configurer
            , ProbeResultMapper<T> mapper) throws SQLException {
        final Object[] result = new Object[1];
        ds.visitFirstConnection((conn) -> {
            try (PreparedStatement ps = conn.preparedStatement(sql)) {
                ps.setQueryTimeout(PROBE_TIMEOUT_SECONDS);
                configurer.configure(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    result[0] = mapper.map(rs);
                }
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });
        return (T) result[0];
    }

    @FunctionalInterface
    interface ProbeConfigurer {
        void configure(PreparedStatement ps) throws SQLException;
    }

    @FunctionalInterface
    interface ProbeResultMapper<T> {
        T map(ResultSet rs) throws SQLException;
    }

    /**
     * 一侧的物理解析结果。
     */
    record PhysicalEnd(DataSourceFactory ds, String dbName, String tableName, String colName, String description) {
        String cacheKey() {
            return tableName + "|" + colName;
        }
    }

    /**
     * 单候选判定结果。
     */
    record VerdictResult(InferenceParse.ValidationVerdict verdict, Double containmentRatio
            , Boolean joinRowFound, String reason) {

        static VerdictResult confirmed(Double containment, Boolean joinRowFound, String reason) {
            return new VerdictResult(InferenceParse.ValidationVerdict.Confirmed, containment, joinRowFound, reason);
        }

        static VerdictResult weak(Double containment, Boolean joinRowFound, String reason) {
            return new VerdictResult(InferenceParse.ValidationVerdict.Weak, containment, joinRowFound, reason);
        }

        static VerdictResult skipped(Double containment, Boolean joinRowFound, String reason) {
            return new VerdictResult(InferenceParse.ValidationVerdict.Skipped, containment, joinRowFound, reason);
        }
    }
}
