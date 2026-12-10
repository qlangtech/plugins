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

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.ds.ColumnMetaData;
import com.qlangtech.tis.plugin.ds.JDBCTypes;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 对象类型详情页「数据预览」的取数逻辑：基于 {@link DataSourceBinding#executeQuery} 做
 * keyset（游标）分页，响应线格式与 datax 的 {@code preview_table_rows} 完全一致，前端
 * {@code PreviewComponent} 无差别消费。
 *
 * <p>取数触发全部来自前端 {@code goPager} 事件：POST 体为
 * {@code {"nextPage":bool,"offsetPointer":[{"val":..,"numeric":..,"key":..}]}}（空/null = 首页），
 * 翻译成 criteria 即「游标列 greaterThan/lessThan + 游标列排序 + page=1/pageSize=N」——
 * 与 datax preview（{@code DataXResultPreviewOrderByCols}）的翻页语义逐一对齐：
 * 下一页 {@code > ? ORDER BY ASC}、上一页 {@code < ? ORDER BY DESC}（上一页行序呈倒序，
 * 与 datax preview 行为一致）。过滤值经 {@code appendWhere} 走 PreparedStatement 绑定，
 * 不拼 SQL 字面量。
 *
 * <p>游标键列取对象类型主键（{@code hasDisablePK} 时回落物理表主键元数据）；游标值的
 * {@code numeric} 标记在响应侧由值本身 {@code instanceof Number/Boolean} 判定，请求侧为
 * true 时把字符串转回 Long/BigDecimal 再绑定，避免数值列上的字符串比较语义。
 *
 * <p>物理表名经 {@link DataSourceBinding#resolvePhysicalTableName(String)} 兜底（legacy 数据
 * {@code physicalTableName} 为空时回落对象类型名）后<b>回填到本次加载出的 binding 实例</b>——
 * {@code executeQuery} 直接读字段本身，而实例每次请求现载，回填是请求内局部的，不影响落盘。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 * @see DefaultOntologyObjectType.DefaultDesc httpProcess 的 previewObjectTypeRows 分支
 */
public final class ObjectTypePreviewRows {

    private static final Logger logger = LoggerFactory.getLogger(ObjectTypePreviewRows.class);

    public static final int DEFAULT_PAGE_SIZE = 15;

    /**
     * 预览单页行数硬顶：预览是「翻着看」的场景，超过这个量级用户不会读，只会拖垮渲染。
     */
    public static final int MAX_PAGE_SIZE = 500;

    private ObjectTypePreviewRows() {
    }

    /**
     * @param domain    本体域
     * @param objTypeName 对象类型名（前端 tab 也用它展示）
     * @param pageSize  请求页大小；null/非法回落 {@link #DEFAULT_PAGE_SIZE}
     * @param postBody  POST JSON 体（PagePointer）；null/空 = 首页
     * @return {@code {header:[{key,blob}], rows:[[..]], headerCursor?:[..], tailerCursor?:[..]}}
     * 键缺席语义与 datax preview 相同：页空时两个游标键省略
     */
    public static JSONObject preview(String domain, String objTypeName, Integer pageSize, JSONObject postBody) {
        if (StringUtils.isEmpty(domain)) {
            throw new IllegalArgumentException("param domain can not be empty");
        }
        if (StringUtils.isEmpty(objTypeName)) {
            throw new IllegalArgumentException("param objectTypeName can not be empty");
        }
        OntologyObjectType objectType = Ontology.loadObjectTypeDetail(domain, objTypeName);
        if (objectType == null) {
            throw new IllegalStateException("object type not found: '" + objTypeName + "' (ontology:" + domain + ")");
        }
        ObjectTypeBinding binding = objectType.getDataSourceBinding();
        if (!(binding instanceof DataSourceBinding dsBinding)) {
            throw new IllegalStateException("objectType:" + objTypeName + " has not bind dataSource");
        }

        final String cursorCol = resolveCursorCol(objectType, dsBinding, objTypeName);
        final List<String> cols = ObjectSetRowQuery.allColNames(objectType.getCols());
        if (!cols.contains(cursorCol)) {
            // 物理表主键回落路径上可能取到属性清单之外的主键列：补进取数清单，header/rows 同步多一列
            cols.add(cursorCol);
        }

        // legacy 兜底：physicalTableName 为空回落对象类型名（executeQuery 只认字段本身），
        // loadObjectTypeDetail 每次现载实例，这里回填是请求内局部的
        dsBinding.physicalTableName = dsBinding.resolvePhysicalTableName(objTypeName);

        // ---- 解析 PagePointer + 组装 criteria：游标过滤 + 主键排序 + 第一页 ----
        ObjectTypeBinding.DataSourceQueryCriteria criteria //
                = buildCriteria(cols, cursorCol, postBody, clampPageSize(pageSize));

        List<RowMap> rows = dsBinding.executeQuery(criteria);

        // ---- 组装响应（线格式与 datax preview_table_rows 一致） ----
        Set<String> blobCols = resolveBlobCols(dsBinding);
        JSONObject result = new JSONObject();

        JSONArray header = new JSONArray(cols.size());
        for (String col : cols) {
            JSONObject colJson = new JSONObject();
            colJson.put("key", col);
            colJson.put("blob", blobCols.contains(col));
            header.add(colJson);
        }
        result.put("header", header);

        JSONArray rowsJson = new JSONArray(rows.size());
        for (RowMap row : rows) {
            JSONArray rowJson = new JSONArray(cols.size());
            for (String col : cols) {
                if (blobCols.contains(col)) {
                    // blob 列值不回传，前端按 header.blob 渲染 <blob> 占位
                    rowJson.add(null);
                } else {
                    Object v = row.get(col);
                    rowJson.add(v == null ? null : String.valueOf(v));
                }
            }
            rowsJson.add(rowJson);
        }
        result.put("rows", rowsJson);

        if (!rows.isEmpty()) {
            result.put("headerCursor", buildCursor(cursorCol, rows.get(0).get(cursorCol)));
            result.put("tailerCursor", buildCursor(cursorCol, rows.get(rows.size() - 1).get(cursorCol)));
        }
        return result;
    }

    /**
     * PagePointer（POST JSON 体）→ 取数 criteria 的翻译：把「游标列过滤 + 游标列排序 +
     * 第一页」这一个出处收敛在本方法，便于离线单测覆盖三种翻页形态。
     *
     * <p>postBody 线格式与 datax preview_table_rows 相同：
     * {@code {"nextPage":bool,"offsetPointer":[{"val":..,"numeric":..,"key":..}]}}；
     * null/空 = 首页（无过滤、主键升序）。下一页 {@code > ? ASC}，上一页 {@code < ? DESC}
     * （上一页行序倒序，与 datax preview 行为一致）；{@code numeric=true} 的游标值先转回
     * 数值再绑定（{@link #toNumber}），避免数值列上的字符串比较语义。
     */
    static ObjectTypeBinding.DataSourceQueryCriteria buildCriteria(
            List<String> cols, String cursorCol, JSONObject postBody, int pageSize) {
        Objects.requireNonNull(cols, "cols can not be null");
        if (StringUtils.isEmpty(cursorCol)) {
            throw new IllegalArgumentException("cursorCol can not be empty");
        }
        boolean nextPage = true;
        String cursorVal = null;
        boolean cursorNumeric = false;
        if (postBody != null && !postBody.isEmpty()) {
            nextPage = postBody.getBooleanValue("nextPage");
            JSONArray offsetPointer = postBody.getJSONArray("offsetPointer");
            if (offsetPointer != null && !offsetPointer.isEmpty()) {
                JSONObject cursor = offsetPointer.getJSONObject(0);
                cursorVal = cursor.getString("val");
                cursorNumeric = cursor.getBooleanValue("numeric");
                if (!StringUtils.equals(cursorCol, cursor.getString("key"))) {
                    throw new IllegalArgumentException("preview cursor key:'" + cursor.getString("key")
                            + "' does not match objectType primary key:'" + cursorCol + "'");
                }
            }
        }

        ObjectTypeBinding.DataSourceQueryCriteria criteria = new ObjectTypeBinding.DataSourceQueryCriteria();
        for (String col : cols) {
            criteria.addTargetCol(col);
        }
        if (cursorVal != null) {
            Object val = cursorNumeric ? toNumber(cursorVal) : cursorVal;
            criteria.addFilter(cursorCol, nextPage ? FilterOperator.greaterThan : FilterOperator.lessThan, val);
        }
        criteria.setOrderBy(cursorCol, (cursorVal == null) ? true : nextPage);
        criteria.setPage(1);
        criteria.setPageSize(pageSize);
        return criteria;
    }

    /**
     * 游标键列：对象类型主键优先，{@code hasDisablePK}（或未取到）回落物理表主键元数据。
     * 两者都没有时预览无法定位翻页游标，直接报错而不是静默退化成无界查询。
     */
    static String resolveCursorCol(OntologyObjectType objectType, DataSourceBinding dsBinding, String objTypeName) {
        String cursorCol = objectType.hasDisablePK()
                ? null : objectType.getPk().map(OntologyProperty::getName).orElse(null);
        if (cursorCol == null) {
            cursorCol = dsBinding.resolveTabCols().stream()
                    .filter(ColumnMetaData::isPk)
                    .map(ColumnMetaData::getName)
                    .findFirst().orElse(null);
        }
        if (cursorCol == null) {
            throw new IllegalStateException("objectType:" + objTypeName
                    + " 无主键（属性与物理表主键均未取到），无法预览分页");
        }
        return cursorCol;
    }

    /**
     * blob 列集合：从物理表元数据的 JDBC 类型判定（BLOB/BINARY/LONGVARBINARY/VARBINARY 族）。
     * 元数据获取失败不阻断预览（blob 列按普通列展示），但必须留日志不静默。
     */
    static Set<String> resolveBlobCols(DataSourceBinding dsBinding) {
        try {
            return dsBinding.resolveTabCols().stream()
                    .filter((colMeta) -> {
                        JDBCTypes jdbcType = colMeta.getType().getJdbcType();
                        return jdbcType == JDBCTypes.BLOB || jdbcType == JDBCTypes.BINARY
                                || jdbcType == JDBCTypes.LONGVARBINARY || jdbcType == JDBCTypes.VARBINARY;
                    })
                    .map(ColumnMetaData::getName)
                    .collect(Collectors.toSet());
        } catch (Exception e) {
            logger.warn("resolve table blob cols failed, blob cols will be treated as ordinary cols", e);
            return Collections.emptySet();
        }
    }

    /**
     * 单元素游标数组 {@code [{"key":..,"val":..,"numeric":..}]}；numeric 由值本身类型判定，
     * 与 {@code ThreadLocalRows#createCursor} 的数值口径一致（数值/布尔 → true）。
     */
    static JSONArray buildCursor(String key, Object val) {
        JSONObject cursor = new JSONObject();
        cursor.put("key", key);
        cursor.put("val", Objects.toString(val, null));
        cursor.put("numeric", (val instanceof Number) || (val instanceof Boolean));
        JSONArray arr = new JSONArray(1);
        arr.add(cursor);
        return arr;
    }

    /**
     * 数值游标的字符串还原：整型优先，带小数点回落 BigDecimal。
     */
    static Object toNumber(String val) {
        try {
            return Long.valueOf(val);
        } catch (NumberFormatException e) {
            return new BigDecimal(val);
        }
    }

    static int clampPageSize(Integer requested) {
        if (requested == null || requested < 1) {
            return DEFAULT_PAGE_SIZE;
        }
        return Math.min(requested, MAX_PAGE_SIZE);
    }
}
