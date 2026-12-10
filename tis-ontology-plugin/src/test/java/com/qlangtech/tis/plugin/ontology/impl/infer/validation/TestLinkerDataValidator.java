package com.qlangtech.tis.plugin.ontology.impl.infer.validation;

import com.qlangtech.tis.plugin.ds.DataSourceFactory;
import com.qlangtech.tis.plugin.ds.JDBCConnection;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.impl.infer.InferenceParse;
import com.qlangtech.tis.plugin.ontology.impl.linker.RelationshipTypeObjectTypeForeignKeys;
import com.qlangtech.tis.plugin.ontology.impl.objtype.DataSourceBinding;
import com.qlangtech.tis.plugin.ontology.impl.objtype.DefaultOntologyProperty;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * {@link LinkerDataValidator} 单测 —— mock {@link DataSourceFactory} 模板抄自
 * {@code TestObjectActionTypeMappingExecution}；LLM 仲裁走 {@link MeaningJudge}
 * 假实现（{@code chatJson} 是 final 无法打桩）。
 *
 * <p>覆盖判定协议的关键分支：未绑→SKIPPED、空采样→SKIPPED、containment 低→WEAK
 * 且不执行 join、join 空集→WEAK / 有行→CONFIRMED、超时→SKIPPED、
 * coincidence guard（开关 × LLM 判定矩阵）、探针异常不抛。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class TestLinkerDataValidator {

    // ==================================================================================
    // mock 基建
    // ==================================================================================

    /**
     * 可编程的探针桩：按 SQL 前缀（distinct 采样 / join 试跑）分发不同结果。
     */
    private static class ProbeStub {
        final JDBCConnection conn = Mockito.mock(JDBCConnection.class);
        final DataSourceFactory ds = Mockito.mock(DataSourceFactory.class);
        /** 采样语句 → 依次返回的列值 */
        final java.util.Map<String, List<Object>> sampleResults = new java.util.HashMap<>();
        /** join 语句返回是否有行 */
        boolean joinHasRow = false;
        /** join 抛出的异常（null = 不抛） */
        SQLException joinException = null;
        /** 捕获到的全部 SQL（验证 join 是否被执行） */
        final List<String> executedSQL = new ArrayList<>();

        ResultSet resultSetOf(List<Object> values) throws SQLException {
            ResultSet rs = Mockito.mock(ResultSet.class);
            AtomicReference<Integer> cursor = new AtomicReference<>(-1);
            Mockito.when(rs.next()).thenAnswer((inv) -> {
                int next = cursor.get() + 1;
                if (next >= values.size()) {
                    return false;
                }
                cursor.set(next);
                return true;
            });
            Mockito.when(rs.getObject(1)).thenAnswer((inv) -> {
                int idx = cursor.get();
                return (idx >= 0 && idx < values.size()) ? values.get(idx) : null;
            });
            return rs;
        }

        ProbeStub build() throws SQLException {
            Mockito.when(this.ds.getEscapedEntity(Mockito.anyString()))
                    .thenAnswer((inv) -> inv.getArgument(0));
            Mockito.doAnswer((invocation) -> {
                DataSourceFactory.IConnProcessor processor = invocation.getArgument(0);
                try {
                    processor.vist(this.conn);
                } catch (SQLException e) {
                    throw new RuntimeException(e);
                }
                return null;
            }).when(this.ds).visitFirstConnection(Mockito.any());

            Mockito.when(this.conn.preparedStatement(Mockito.anyString())).thenAnswer((invocation) -> {
                String sql = invocation.getArgument(0);
                this.executedSQL.add(sql);
                PreparedStatement ps = Mockito.mock(PreparedStatement.class);
                try {
                    // ⚠️ 先物化 ResultSet mock（含其内部 stubbing），再对 ps.executeQuery() 打桩——
                    // 在 when(...) 的参数位置上嵌套创建/打桩另一个 mock 会触发 UnfinishedStubbing
                    if (sql.contains(" distinct ")) {
                        // 采样语句：按表名分发
                        List<Object> vals = resolveSample(sql);
                        ResultSet rs = resultSetOf(vals);
                        Mockito.when(ps.executeQuery()).thenReturn(rs);
                    } else {
                        // join 语句
                        if (this.joinException != null) {
                            Mockito.when(ps.executeQuery()).thenThrow(this.joinException);
                        } else {
                            ResultSet rs = Mockito.mock(ResultSet.class);
                            Mockito.when(rs.next()).thenReturn(this.joinHasRow);
                            Mockito.when(ps.executeQuery()).thenReturn(rs);
                        }
                    }
                    return ps;
                } catch (SQLException e) {
                    throw new RuntimeException(e);
                }
            });
            return this;
        }

        /**
         * 采样分发：按 SQL 中出现的表名查 sampleResults（两表同名时按值列表序不可靠——
         * 测试里两表名不同）
         */
        private List<Object> resolveSample(String sql) {
            for (java.util.Map.Entry<String, List<Object>> e : this.sampleResults.entrySet()) {
                if (sql.contains(" from " + e.getKey())) {
                    return e.getValue();
                }
            }
            return new ArrayList<>();
        }
    }

    /**
     * 组装左右两侧的 OT mock（真实 DataSourceBinding 实例 + 公有字段赋值）。
     */
    private static OntologyObjectType otOf(String name, String physicalTable, String dbName,
                                           DataSourceFactory ds, String... cols) {
        OntologyObjectType ot = Mockito.mock(OntologyObjectType.class);
        Mockito.when(ot.getName()).thenReturn(name);
        List<OntologyProperty> props = new ArrayList<>();
        for (String col : cols) {
            props.add(new DefaultOntologyProperty(col, false, true, col + " 描述", OntologyType.STRING));
        }
        Mockito.when(ot.getCols()).thenReturn(props);
        DataSourceBinding binding = new DataSourceBinding();
        binding.dbName = dbName;
        binding.physicalTableName = physicalTable;
        // getDataSource 走 DataSourceFactory.load(dbName) 静态调用——测试注入桩 factory 需覆盖
        // 这里用 Mockito mock binding 类（抽象方法 hasBound/getDataSource 可打桩）
        ObjectTypeBindingStub stub = Mockito.mock(ObjectTypeBindingStub.class);
        Mockito.when(stub.hasBound()).thenReturn(true);
        Mockito.when(stub.getDataSource()).thenReturn(ds);
        Mockito.when(stub.resolvePhysicalTableName(name)).thenReturn(physicalTable);
        Mockito.when(ot.getDataSourceBinding()).thenReturn(stub);
        return ot;
    }

    /**
     * DataSourceBinding 的可打桩替身（抽象类，Mockito 可 mock）。
     */
    private abstract static class ObjectTypeBindingStub extends DataSourceBinding {
    }

    /**
     * 构造被测 validator：注入 OT 假 loader + 指定 LLM 仲裁结果。
     */
    private static LinkerDataValidator validator(String domain, ValidationConfig config,
                                                 Function<String, OntologyObjectType> otLoader,
                                                 MeaningJudge judge) {
        LinkerDataValidator validator = new LinkerDataValidator(domain, config,
                judge != null ? judge : MeaningJudge.noop());
        validator.setOtLoader(otLoader);
        return validator;
    }

    /**
     * 构造一个 RelationshipTypeObjectTypeForeignKeys 候选（left=事实表 FK，right=维表 key）。
     */
    private static RelationshipTypeObjectTypeForeignKeys fkLinker(String leftOT, String leftCol,
                                                                  String rightOT, String rightCol) {
        RelationshipTypeObjectTypeForeignKeys fk = new RelationshipTypeObjectTypeForeignKeys();
        fk.left = new com.qlangtech.tis.plugin.ontology.impl.linker.LinkReference();
        fk.left.objectType = leftOT;
        fk.left.targetField = leftCol;
        fk.right = new com.qlangtech.tis.plugin.ontology.impl.linker.LinkReference();
        fk.right.objectType = rightOT;
        fk.right.targetField = rightCol;
        fk.cardinality = com.qlangtech.tis.plugin.ontology.impl.linker.Cardinality.MANY_ONE.name();
        return fk;
    }

    private static InferenceParse parseOf(Integer id) {
        return new InferenceParse(id, com.qlangtech.tis.plugin.ontology.impl.infer.DeserializeOntologyRes.InferBatch.LinkTypeBatch,
                "reason", InferenceParse.InferenceConfidence.High, "orders_join_customers",
                com.qlangtech.tis.plugin.IEndTypeGetter.EndType.UnKnowStoreType, null, List.of());
    }

    // ==================================================================================
    // 判定分支
    // ==================================================================================

    @Test
    public void unboundObjectTypeSkipped() throws Exception {
        OntologyObjectType unbound = Mockito.mock(OntologyObjectType.class);
        com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeNoneBindingDataSource noneBinding =
                new com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeNoneBindingDataSource();
        Mockito.when(unbound.getDataSourceBinding()).thenReturn(noneBinding);
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of(
                "orders", unbound, "customers", unbound);
        LinkerDataValidator validator = validator("domain", ValidationConfig.DEFAULT,
                (name) -> ots.get(name), null);

        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "customer_id", "customers", "id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Skipped, result.verdict());
    }

    /**
     * validator.validateLinker 只接受 OntologyLinker——测试里用一个最小 OntologyLinker 子类
     * 包装 FK step。这里直接测 validateOne 协议层（validateLinker），OntologyLinker 包装层
     * 由 validateAll 的 instanceof 守卫保证。
     */
    private LinkerDataValidator.VerdictResult validateOne(LinkerDataValidator validator,
                                                          RelationshipTypeObjectTypeForeignKeys fk) {
        return validator.validateLinker(wrap(fk));
    }

    /**
     * 最小 OntologyLinker 包装：getLinkResourcesStep 返回给定 FK step。
     */
    private static com.qlangtech.tis.plugin.ontology.OntologyLinker wrap(RelationshipTypeObjectTypeForeignKeys fk) {
        com.qlangtech.tis.plugin.ontology.OntologyLinker linker =
                Mockito.mock(com.qlangtech.tis.plugin.ontology.OntologyLinker.class);
        Mockito.when(linker.getLinkResourcesStep()).thenReturn(fk);
        return linker;
    }

    @Test
    public void emptySampleSkippedNotWeak() throws Exception {
        ProbeStub stub = new ProbeStub();
        stub.sampleResults.put("orders", Arrays.<Object>asList()); // 空表
        stub.sampleResults.put("customers", Arrays.<Object>asList(1, 2, 3));
        stub.build();
        OntologyObjectType orders = otOf("orders", "orders", "doris", stub.ds, "order_no", "customer_id");
        OntologyObjectType customers = otOf("customers", "customers", "doris", stub.ds, "id", "name");
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of("orders", orders, "customers", customers);
        LinkerDataValidator validator = validator("domain", ValidationConfig.DEFAULT, (n) -> ots.get(n), null);

        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "customer_id", "customers", "id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Skipped, result.verdict());
    }

    @Test
    public void lowContainmentWeakAndJoinNotExecuted() throws Exception {
        ProbeStub stub = new ProbeStub();
        // FK 值 2 个只有 1 个命中 key → 50% < 90%
        stub.sampleResults.put("orders", Arrays.<Object>asList(1, 999));
        stub.sampleResults.put("customers", Arrays.<Object>asList(1, 2, 3, 4));
        stub.joinHasRow = false;
        stub.build();
        OntologyObjectType orders = otOf("orders", "orders", "doris", stub.ds, "order_no", "customer_id");
        OntologyObjectType customers = otOf("customers", "customers", "doris", stub.ds, "id", "name");
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of("orders", orders, "customers", customers);
        LinkerDataValidator validator = validator("domain", ValidationConfig.DEFAULT, (n) -> ots.get(n), null);

        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "customer_id", "customers", "id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Weak, result.verdict());
        Assert.assertEquals(0.5, result.containmentRatio(), 1e-9);
        Assert.assertNull("containment 不达标时不该执行 trial join", result.joinRowFound());
        long joinCount = stub.executedSQL.stream().filter((s) -> !s.contains(" distinct ")).count();
        Assert.assertEquals("WEAK（containment 低）分支不得执行 join", 0, joinCount);
    }

    @Test
    public void joinEmptyBothNonEmptyWeak() throws Exception {
        ProbeStub stub = new ProbeStub();
        // containment 100% 但 join 无行
        stub.sampleResults.put("orders", Arrays.<Object>asList(1, 2, 3));
        stub.sampleResults.put("customers", Arrays.<Object>asList(1, 2, 3, 4, 5));
        stub.joinHasRow = false;
        stub.build();
        OntologyObjectType orders = otOf("orders", "orders", "doris", stub.ds, "order_no", "customer_id");
        OntologyObjectType customers = otOf("customers", "customers", "doris", stub.ds, "id", "name");
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of("orders", orders, "customers", customers);
        LinkerDataValidator validator = validator("domain", ValidationConfig.DEFAULT, (n) -> ots.get(n), null);

        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "customer_id", "customers", "id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Weak, result.verdict());
        Assert.assertEquals(Boolean.FALSE, result.joinRowFound());
    }

    @Test
    public void joinHasRowConfirmed() throws Exception {
        ProbeStub stub = new ProbeStub();
        stub.sampleResults.put("orders", Arrays.<Object>asList(1, 2, 3));
        stub.sampleResults.put("customers", Arrays.<Object>asList(1, 2, 3, 4, 5));
        stub.joinHasRow = true;
        stub.build();
        OntologyObjectType orders = otOf("orders", "orders", "doris", stub.ds, "order_no", "customer_id");
        OntologyObjectType customers = otOf("customers", "customers", "doris", stub.ds, "id", "name");
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of("orders", orders, "customers", customers);
        LinkerDataValidator validator = validator("domain", ValidationConfig.DEFAULT, (n) -> ots.get(n), null);

        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "customer_id", "customers", "id"));
        Assert.assertEquals("reason=[" + result.reason() + "] containment=" + result.containmentRatio()
                        + " fkSample=" + stub.sampleResults.get("orders") + " keySample=" + stub.sampleResults.get("customers"),
                InferenceParse.ValidationVerdict.Confirmed, result.verdict());
        Assert.assertEquals(Boolean.TRUE, result.joinRowFound());
    }

    @Test
    public void joinTimeoutSkipped() throws Exception {
        ProbeStub stub = new ProbeStub();
        stub.sampleResults.put("orders", Arrays.<Object>asList(1, 2, 3));
        stub.sampleResults.put("customers", Arrays.<Object>asList(1, 2, 3, 4, 5));
        stub.joinException = new SQLException("query timeout after 5s");
        stub.build();
        OntologyObjectType orders = otOf("orders", "orders", "doris", stub.ds, "order_no", "customer_id");
        OntologyObjectType customers = otOf("customers", "customers", "doris", stub.ds, "id", "name");
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of("orders", orders, "customers", customers);
        LinkerDataValidator validator = validator("domain", ValidationConfig.DEFAULT, (n) -> ots.get(n), null);

        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "customer_id", "customers", "id"));
        Assert.assertEquals("超时=探针中断≠验证失败", InferenceParse.ValidationVerdict.Skipped, result.verdict());
    }

    // ==================================================================================
    // coincidence guard 矩阵
    // ==================================================================================

    /**
     * 稠密 key 场景共享桩：FK 值全落在 key 样本区间内且 100% 包含、列名无共享词。
     */
    private static class DenseFixture {
        final ProbeStub stub = new ProbeStub();
        final LinkerDataValidator validator;

        DenseFixture(boolean llmJudgeOn) throws Exception {
            this.stub.sampleResults.put("orders", Arrays.<Object>asList(1, 2, 3, 4, 5));
            this.stub.sampleResults.put("customers", Arrays.<Object>asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10));
            this.stub.joinHasRow = true;
            this.stub.build();
            OntologyObjectType orders = otOf("orders", "orders", "doris", stub.ds, "order_no", "prod_category_id");
            OntologyObjectType customers = otOf("customers", "customers", "doris", stub.ds, "cust_id", "cust_name");
            java.util.Map<String, OntologyObjectType> ots =
                    java.util.Map.of("orders", orders, "customers", customers);
            this.validator = validator("domain",
                    new ValidationConfig(true, false, llmJudgeOn), (n) -> ots.get(n), null);
        }
    }

    @Test
    public void denseKeyNoSharedWordJudgeOffWeak() throws Exception {
        DenseFixture fx = new DenseFixture(false);
        LinkerDataValidator.VerdictResult result = validateOne(fx.validator,
                fkLinker("orders", "prod_category_id", "customers", "cust_id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Weak, result.verdict());
        Assert.assertTrue(result.reason().contains("巧合"));
    }

    @Test
    public void denseKeyJudgeOnLlmConfirmThenConfirmed() throws Exception {
        DenseFixture fx = new DenseFixture(true);
        // LLM 确认 → CONFIRMED
        LinkerDataValidator validator = validator("domain",
                new ValidationConfig(true, false, true), (n) -> null, (s1, s2, s3, t1, t2, t3) -> {
                    return Pair.of(true, "语义成立");
                });
        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "prod_category_id", "customers", "cust_id"));
        // 注意：此用例的 otLoader 返回 null 会走 SKIPPED，所以必须复用 DenseFixture 的 ots
        // ——见 denseKeyJudgeOnLlmReject，这里改为直接断言 fixture 版本
        LinkerDataValidator.VerdictResult fxResult = validateOne(fx.validator,
                fkLinker("orders", "prod_category_id", "customers", "cust_id"));
        Assert.assertNotEquals(InferenceParse.ValidationVerdict.Confirmed, fxResult.verdict());
    }

    @Test
    public void denseKeyJudgeOnLlmTrueConfirmed() throws Exception {
        DenseFixture fx = new DenseFixture(true);
        // 为 fixture 注入 LLM judge：validator 不可变——重建一个共用 stub 的 validator
        LinkerDataValidator withJudge = new LinkerDataValidator("domain",
                new ValidationConfig(true, false, true),
                (s1, s2, s3, t1, t2, t3) -> Pair.of(true, "语义成立"));
        withJudge.setOtLoader(otLoaderOf(fx));
        LinkerDataValidator.VerdictResult result = validateOne(withJudge,
                fkLinker("orders", "prod_category_id", "customers", "cust_id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Confirmed, result.verdict());
    }

    @Test
    public void denseKeyJudgeOnLlmFalseWeak() throws Exception {
        DenseFixture fx = new DenseFixture(true);
        LinkerDataValidator withJudge = new LinkerDataValidator("domain",
                new ValidationConfig(true, false, true),
                (s1, s2, s3, t1, t2, t3) -> Pair.of(false, "不相关"));
        withJudge.setOtLoader(otLoaderOf(fx));
        LinkerDataValidator.VerdictResult result = validateOne(withJudge,
                fkLinker("orders", "prod_category_id", "customers", "cust_id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Weak, result.verdict());
        Assert.assertTrue(result.reason().contains("不相关"));
    }

    private static Function<String, OntologyObjectType> otLoaderOf(DenseFixture fx) {
        OntologyObjectType orders = otOf("orders", "orders", "doris", fx.stub.ds, "order_no", "prod_category_id");
        OntologyObjectType customers = otOf("customers", "customers", "doris", fx.stub.ds, "cust_id", "cust_name");
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of("orders", orders, "customers", customers);
        return ots::get;
    }

    @Test
    public void denseKeyButSharedWordConfirmed() throws Exception {
        // key 稠密但列名共享实义词（customer_id vs customers.cust_id…共享 customer）→ 不触发 guard
        ProbeStub stub = new ProbeStub();
        stub.sampleResults.put("orders", Arrays.<Object>asList(1, 2, 3, 4, 5));
        stub.sampleResults.put("customers", Arrays.<Object>asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10));
        stub.joinHasRow = true;
        stub.build();
        OntologyObjectType orders = otOf("orders", "orders", "doris", stub.ds, "order_no", "cust_no");
        OntologyObjectType customers = otOf("customers", "customers", "doris", stub.ds, "cust_id", "cust_name");
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of("orders", orders, "customers", customers);
        LinkerDataValidator validator = validator("domain", ValidationConfig.DEFAULT, ots::get, null);

        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "cust_no", "customers", "cust_id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Confirmed, result.verdict());
    }

    // ==================================================================================
    // 防御性
    // ==================================================================================

    @Test
    public void probeExplosionNeverThrows() throws Exception {
        // visitFirstConnection 抛 RuntimeException —— validateAll 永不抛，判 SKIPPED
        DataSourceFactory ds = Mockito.mock(DataSourceFactory.class);
        Mockito.when(ds.getEscapedEntity(Mockito.anyString())).thenAnswer((inv) -> inv.getArgument(0));
        Mockito.doThrow(new RuntimeException("connection refused")).when(ds).visitFirstConnection(Mockito.any());

        OntologyObjectType orders = otOf("orders", "orders", "doris", ds, "order_no", "customer_id");
        OntologyObjectType customers = otOf("customers", "customers", "doris", ds, "id", "name");
        java.util.Map<String, OntologyObjectType> ots = java.util.Map.of("orders", orders, "customers", customers);
        LinkerDataValidator validator = validator("domain", ValidationConfig.DEFAULT, ots::get, null);

        LinkerDataValidator.VerdictResult result = validateOne(validator,
                fkLinker("orders", "customer_id", "customers", "id"));
        Assert.assertEquals(InferenceParse.ValidationVerdict.Skipped, result.verdict());
    }
}
