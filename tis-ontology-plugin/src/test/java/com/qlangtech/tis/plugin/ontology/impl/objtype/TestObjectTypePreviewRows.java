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
package com.qlangtech.tis.plugin.ontology.impl.objtype;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.plugin.ds.ColumnMetaData;
import com.qlangtech.tis.plugin.ds.DataType;
import com.qlangtech.tis.plugin.ds.JDBCTypes;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.IPluginContext;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * 对象类型详情页「数据预览」端点（{@code DefaultDesc.httpProcess} 的
 * {@code previewObjectTypeRows} 分支）打桩单测。
 *
 * <p>验证面：
 * <ol>
 *   <li>{@link ObjectTypePreviewRows#buildCriteria}：PagePointer → criteria 三种翻页形态
 *       （首页无过滤 ASC / 下页 greaterThan ASC / 上页 lessThan DESC）、numeric 游标值还原、
 *       游标 key 不匹配拒绝；</li>
 *   <li>游标构建与数值判定（{@link ObjectTypePreviewRows#buildCursor}）；</li>
 *   <li>pageSize 夹取、游标键列回落（对象类型 PK → 物理表 PK → 报错）；</li>
 *   <li>httpProcess 端点编排：参数校验与 type 分派（descriptor 注册可达性用 Assume 守卫，
 *       参考 TestWorkshopAIGenerateEndpoint）。</li>
 * </ol>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 * @see ObjectTypePreviewRows
 * @see TestDataSourceBindingAggregation 同包离线测试的 Proxy 桩惯例
 */
public class TestObjectTypePreviewRows {

    /**
     * 嵌套 Descriptor 的 getId() 是外层宿主类名（Descriptor 构造期 clazz=getEnclosingClass()），
     * PluginAction 按 impl 反查走的就是这个值，与前端传入的 impl 参数同款
     */
    private static final String IMPL_DEFAULT_DESC //
            = "com.qlangtech.tis.plugin.ontology.impl.objtype.DefaultOntologyObjectType";

    // ──────────────────── 1. buildCriteria：PagePointer → criteria ────────────────────

    private static final List<String> COLS = List.of("oid", "name", "amount");

    @Test
    public void testFirstPageNoFilterOrderByAsc() {
        JSONObject postBody = new JSONObject();
        ObjectTypeBinding.DataSourceQueryCriteria criteria //
                = ObjectTypePreviewRows.buildCriteria(COLS, "oid", postBody, 15);

        Assert.assertTrue("首页无过滤", criteria.getFilters().isEmpty());
        Assert.assertEquals("首页主键升序", "oid", criteria.getOrderByCol());
        Assert.assertTrue("首页升序", criteria.isOrderByAsc());
        Assert.assertEquals(15, criteria.getPageSize().intValue());
        Assert.assertEquals("page=1 即无偏移", 0, criteria.getSkip());
        // 全部列进入 targetCols（appendWhere 过滤白名单与 setOrderBy 判据都依赖它）
        Assert.assertEquals(COLS.size(), criteria.getTargetCols().size());
    }

    @Test
    public void testFirstPageNullBodyEqualsEmpty() {
        ObjectTypeBinding.DataSourceQueryCriteria criteria //
                = ObjectTypePreviewRows.buildCriteria(COLS, "oid", null, 15);
        Assert.assertTrue(criteria.getFilters().isEmpty());
        Assert.assertTrue(criteria.isOrderByAsc());
    }

    @Test
    public void testNextPageGreaterThanAsc() {
        JSONObject postBody = new JSONObject();
        postBody.put("nextPage", true);
        JSONArray offsetPointer = new JSONArray();
        JSONObject cursor = new JSONObject();
        cursor.put("key", "oid");
        cursor.put("val", "100");
        cursor.put("numeric", true);
        offsetPointer.add(cursor);
        postBody.put("offsetPointer", offsetPointer);

        ObjectTypeBinding.DataSourceQueryCriteria criteria //
                = ObjectTypePreviewRows.buildCriteria(COLS, "oid", postBody, 30);

        Assert.assertEquals("下一页恰好一条游标过滤", 1, criteria.getFilters().size());
        ObjectTypeBinding.FilterCriterion criterion = criteria.getFilters().get(0);
        Assert.assertEquals("oid", criterion.property());
        Assert.assertEquals(FilterOperator.greaterThan, criterion.operator());
        Assert.assertEquals("numeric 游标还原成 Long 再绑定", 100L, criterion.value());
        Assert.assertEquals("oid", criteria.getOrderByCol());
        Assert.assertTrue("下一页升序", criteria.isOrderByAsc());
        Assert.assertEquals(30, criteria.getPageSize().intValue());
    }

    @Test
    public void testPrevPageLessThanDesc() {
        JSONObject postBody = new JSONObject();
        postBody.put("nextPage", false);
        JSONArray offsetPointer = new JSONArray();
        JSONObject cursor = new JSONObject();
        cursor.put("key", "oid");
        cursor.put("val", "ORD-0001");
        cursor.put("numeric", false);
        offsetPointer.add(cursor);
        postBody.put("offsetPointer", offsetPointer);

        ObjectTypeBinding.DataSourceQueryCriteria criteria //
                = ObjectTypePreviewRows.buildCriteria(COLS, "oid", postBody, 15);

        Assert.assertEquals(1, criteria.getFilters().size());
        ObjectTypeBinding.FilterCriterion criterion = criteria.getFilters().get(0);
        Assert.assertEquals(FilterOperator.lessThan, criterion.operator());
        Assert.assertEquals("非 numeric 游标按字符串绑定", "ORD-0001", criterion.value());
        Assert.assertFalse("上一页降序", criteria.isOrderByAsc());
    }

    @Test
    public void testCursorKeyMismatchRejected() {
        JSONObject postBody = new JSONObject();
        postBody.put("nextPage", true);
        JSONArray offsetPointer = new JSONArray();
        JSONObject cursor = new JSONObject();
        cursor.put("key", "not_pk_col");
        cursor.put("val", "100");
        cursor.put("numeric", true);
        offsetPointer.add(cursor);
        postBody.put("offsetPointer", offsetPointer);

        try {
            ObjectTypePreviewRows.buildCriteria(COLS, "oid", postBody, 15);
            Assert.fail("游标 key 与主键列不一致必须拒绝");
        } catch (IllegalArgumentException e) {
            Assert.assertTrue(e.getMessage().contains("not_pk_col"));
        }
    }

    // ──────────────────── 2. 游标构建 ────────────────────

    @Test
    public void testBuildCursorNumericDetermination() {
        JSONArray longCursor = ObjectTypePreviewRows.buildCursor("oid", 100L);
        JSONObject longJson = longCursor.getJSONObject(0);
        Assert.assertEquals("oid", longJson.getString("key"));
        Assert.assertEquals("100", longJson.getString("val"));
        Assert.assertTrue("数值 → numeric", longJson.getBooleanValue("numeric"));

        JSONArray strCursor = ObjectTypePreviewRows.buildCursor("oid", "ORD-1");
        Assert.assertFalse("字符串 → 非 numeric", strCursor.getJSONObject(0).getBooleanValue("numeric"));

        JSONArray boolCursor = ObjectTypePreviewRows.buildCursor("oid", Boolean.TRUE);
        Assert.assertTrue("布尔 → numeric（与 ThreadLocalRows 数值口径一致）",
                boolCursor.getJSONObject(0).getBooleanValue("numeric"));

        JSONArray nullCursor = ObjectTypePreviewRows.buildCursor("oid", null);
        Assert.assertNull(nullCursor.getJSONObject(0).getString("val"));
        Assert.assertFalse(nullCursor.getJSONObject(0).getBooleanValue("numeric"));
    }

    @Test
    public void testToNumber() {
        Assert.assertEquals(100L, ObjectTypePreviewRows.toNumber("100"));
        Assert.assertEquals(new BigDecimal("12.5"), ObjectTypePreviewRows.toNumber("12.5"));
    }

    // ──────────────────── 3. pageSize 夹取与游标键列回落 ────────────────────

    @Test
    public void testClampPageSize() {
        Assert.assertEquals(ObjectTypePreviewRows.DEFAULT_PAGE_SIZE, ObjectTypePreviewRows.clampPageSize(null));
        Assert.assertEquals(ObjectTypePreviewRows.DEFAULT_PAGE_SIZE, ObjectTypePreviewRows.clampPageSize(0));
        Assert.assertEquals(ObjectTypePreviewRows.DEFAULT_PAGE_SIZE, ObjectTypePreviewRows.clampPageSize(-5));
        Assert.assertEquals(30, ObjectTypePreviewRows.clampPageSize(30));
        Assert.assertEquals(ObjectTypePreviewRows.MAX_PAGE_SIZE, ObjectTypePreviewRows.clampPageSize(9999));
    }

    @Test
    public void testCursorColPreferOntologyPk() {
        OntologyObjectType objectType = Mockito.mock(OntologyObjectType.class);
        Mockito.when(objectType.hasDisablePK()).thenReturn(false);
        OntologyProperty pk = Mockito.mock(OntologyProperty.class);
        Mockito.when(pk.getName()).thenReturn("oid");
        Mockito.when(objectType.getPk()).thenReturn(Optional.of(pk));

        Assert.assertEquals("oid", ObjectTypePreviewRows.resolveCursorCol(
                objectType, Mockito.mock(DataSourceBinding.class), "order"));
    }

    @Test
    public void testCursorColFallbackPhysicalPk() {
        OntologyObjectType objectType = Mockito.mock(OntologyObjectType.class);
        Mockito.when(objectType.hasDisablePK()).thenReturn(true);

        ColumnMetaData physicalPk = new ColumnMetaData(0, "id", new DataType(JDBCTypes.BIGINT), true, false);
        ColumnMetaData ordinary = new ColumnMetaData(1, "name", new DataType(JDBCTypes.VARCHAR, 64), false, true);
        DataSourceBinding dsBinding = Mockito.mock(DataSourceBinding.class);
        Mockito.when(dsBinding.resolveTabCols()).thenReturn(List.of(physicalPk, ordinary));

        Assert.assertEquals("关闭对象类型 PK 时回落物理表主键", "id",
                ObjectTypePreviewRows.resolveCursorCol(objectType, dsBinding, "order"));
    }

    @Test
    public void testCursorColAbsentRejected() {
        OntologyObjectType objectType = Mockito.mock(OntologyObjectType.class);
        Mockito.when(objectType.hasDisablePK()).thenReturn(true);
        Mockito.when(objectType.getPk()).thenReturn(Optional.empty());

        ColumnMetaData noPk = new ColumnMetaData(0, "name", new DataType(JDBCTypes.VARCHAR, 64), false, true);
        DataSourceBinding dsBinding = Mockito.mock(DataSourceBinding.class);
        Mockito.when(dsBinding.resolveTabCols()).thenReturn(List.of(noPk));

        try {
            ObjectTypePreviewRows.resolveCursorCol(objectType, dsBinding, "order");
            Assert.fail("无主键必须报错而不是静默退化成无界查询");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("order"));
        }
    }

    // ──────────────────── 4. httpProcess 端点编排 ────────────────────

    private static boolean descRoutable() {
        try {
            // PluginAction.doDescriptionProcess 按 impl 全类名反查 descriptor（前端传 impl 参数）
            return com.qlangtech.tis.TIS.get().getDescriptor(IMPL_DEFAULT_DESC) != null;
        } catch (Throwable t) {
            return false;
        }
    }

    private IControlMsgHandler newMsgHandler(String type, String domain, String objTypeName) {
        IControlMsgHandler msgHandler = Mockito.mock(IControlMsgHandler.class);
        Mockito.when(msgHandler.getString("type")).thenReturn(type);
        Mockito.when(msgHandler.getString("ontologyDomainId")).thenReturn(domain);
        Mockito.when(msgHandler.getString("object-type")).thenReturn(objTypeName);
        return msgHandler;
    }

    @Test
    public void testDescriptorRoutableByImplName() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", descRoutable());
        Assert.assertNotNull("DefaultDesc 必须被 sezpoz 扫到（@TISExtension），前端按 impl 全类名路由",
                com.qlangtech.tis.TIS.get().getDescriptor(IMPL_DEFAULT_DESC));
    }

    @Test
    public void testHttpProcessMissingTypeRejected() throws Exception {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", descRoutable());
        DefaultOntologyObjectType.DefaultDesc desc = new DefaultOntologyObjectType.DefaultDesc();
        try {
            desc.httpProcess(newMsgHandler(null, "domain", "order"),
                    Mockito.mock(IPluginContext.class), new DefaultContext());
            Assert.fail("type 缺失必须拒绝");
        } catch (IllegalArgumentException e) {
            Assert.assertTrue(e.getMessage().contains("type"));
        }
    }

    @Test
    public void testHttpProcessIllegalTypeRejected() throws Exception {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", descRoutable());
        DefaultOntologyObjectType.DefaultDesc desc = new DefaultOntologyObjectType.DefaultDesc();
        try {
            desc.httpProcess(newMsgHandler("unknown_type", "domain", "order"),
                    Mockito.mock(IPluginContext.class), new DefaultContext());
            Assert.fail("未知 type 必须拒绝");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("unknown_type"));
        }
    }

    @Test
    public void testHttpProcessMissingDomainRejected() throws Exception {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", descRoutable());
        DefaultOntologyObjectType.DefaultDesc desc = new DefaultOntologyObjectType.DefaultDesc();
        try {
            desc.httpProcess(newMsgHandler("previewObjectTypeRows", "", "order"),
                    Mockito.mock(IPluginContext.class), new DefaultContext());
            Assert.fail("ontologyDomainId 缺失必须拒绝");
        } catch (IllegalArgumentException e) {
            Assert.assertTrue(e.getMessage().contains("ontologyDomainId"));
        }
    }

    @Test
    public void testHttpProcessMissingObjectTypeRejected() throws Exception {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", descRoutable());
        DefaultOntologyObjectType.DefaultDesc desc = new DefaultOntologyObjectType.DefaultDesc();
        try {
            desc.httpProcess(newMsgHandler("previewObjectTypeRows", "domain", null),
                    Mockito.mock(IPluginContext.class), new DefaultContext());
            Assert.fail("object-type 缺失必须拒绝");
        } catch (IllegalArgumentException e) {
            Assert.assertTrue(e.getMessage().contains(Objects.requireNonNull("object-type")));
        }
    }
}
