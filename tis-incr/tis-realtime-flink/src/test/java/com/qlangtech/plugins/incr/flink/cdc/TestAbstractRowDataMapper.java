/**
 *   Licensed to the Apache Software Foundation (ASF) under one
 *   or more contributor license agreements.  See the NOTICE file
 *   distributed with this work for additional information
 *   regarding copyright ownership.  The ASF licenses this file
 *   to you under the Apache License, Version 2.0 (the
 *   "License"); you may not use this file except in compliance
 *   with the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

package com.qlangtech.plugins.incr.flink.cdc;

import com.qlangtech.tis.plugin.ds.DataType;
import com.qlangtech.tis.plugin.ds.IColMetaGetter;
import com.qlangtech.tis.plugin.ds.JDBCTypes;
import com.qlangtech.tis.plugins.incr.flink.cdc.BasicFlinkDataMapper;
import org.apache.flink.table.types.AtomicDataType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * @author: 百岁（baisui@qlangtech.com）
 * @create: 2022-09-21 16:17
 **/
public class TestAbstractRowDataMapper {

    @Test
    public void testGetTypeRoot(){
        AtomicDataType type = new AtomicDataType(new SmallIntType(true));
        System.out.println( type.getLogicalType().getTypeRoot());
    }

    /**
     * MySQL 的 GEOMETRY 族（POINT/LINESTRING/POLYGON 等）列在 JDBC 元数据中上报为
     * Types.BINARY 且 columnSize 恒为 0，Flink CDC 的 VarBinaryType 要求 length 在
     * [1, Integer.MAX_VALUE] 区间，此时须退化为无长度限制的 VARBINARY(MAX_LENGTH)
     */
    @Test
    public void testGeometryBinaryZeroColSizeDegradToUnboundedVarBinary() {
        DataType pointType = DataType.create(JDBCTypes.BINARY.getType(), "GEOMETRY", 0);
        IColMetaGetter pointCol = IColMetaGetter.create("point_c", pointType);
        BasicFlinkDataMapper.DefaultTypeVisitor visitor
                = new BasicFlinkDataMapper.DefaultTypeVisitor(pointCol, 39);
        FlinkCol col = visitor.blobType(pointType);

        org.apache.flink.cdc.common.types.VarBinaryType cdcType = (org.apache.flink.cdc.common.types.VarBinaryType)
                col.flinkCDCPipelineEventProcess.getDataType();
        assertEquals(org.apache.flink.cdc.common.types.VarBinaryType.MAX_LENGTH, cdcType.getLength());
    }

    @Test
    public void testNormalBinaryColSizeKept() {
        DataType binType = DataType.create(JDBCTypes.BINARY.getType(), "BINARY", 255);
        IColMetaGetter binCol = IColMetaGetter.create("file_uuid", binType);
        BasicFlinkDataMapper.DefaultTypeVisitor visitor
                = new BasicFlinkDataMapper.DefaultTypeVisitor(binCol, 0);
        FlinkCol col = visitor.blobType(binType);

        org.apache.flink.cdc.common.types.VarBinaryType cdcType = (org.apache.flink.cdc.common.types.VarBinaryType)
                col.flinkCDCPipelineEventProcess.getDataType();
        assertEquals(255, cdcType.getLength());
    }

    /**
     * <pre>
     * MEDIUMINT UNSIGNED 在 JDBC 元数据中上报为无符号整型，TIS 侧升格为 BIGINT(8) 但
     * decimalDigits 透传 -1；bigInt 的 unsigned 分支将其路由到 decimal 通道时，
     * scale=-1 对 Flink DecimalType 非法（要求 0 <= scale <= precision），部署 uber jar 时崩溃：
     * ValidationException: Decimal scale must be between 0 and the precision 8 (both inclusive).
     * （20261227231806 mysql_mysql_e2e_fulltype medium_un_c 实证）须归一为 decimal(8,0)
     * </pre>
     */
    @Test
    public void testUnsignedBigIntWithoutScaleNormalizeToDecimalScaleZero() {
        DataType mediumUnType = DataType.create(JDBCTypes.BIGINT.getType(), "MEDIUMINT UNSIGNED", 8);
        mediumUnType.setDecimalDigits(-1);
        IColMetaGetter mediumUnCol = IColMetaGetter.create("medium_un_c", mediumUnType);
        BasicFlinkDataMapper.DefaultTypeVisitor visitor
                = new BasicFlinkDataMapper.DefaultTypeVisitor(mediumUnCol, 6);
        // 不带 scale 兜底时此调用即抛 ValidationException
        FlinkCol col = visitor.bigInt(mediumUnType);

        org.apache.flink.table.types.logical.DecimalType flinkType =
                (org.apache.flink.table.types.logical.DecimalType) col.type.getLogicalType();
        assertEquals(8, flinkType.getPrecision());
        assertEquals(0, flinkType.getScale());

        org.apache.flink.cdc.common.types.DecimalType cdcType = (org.apache.flink.cdc.common.types.DecimalType)
                col.flinkCDCPipelineEventProcess.getDataType();
        assertEquals(8, cdcType.getPrecision());
        assertEquals(0, cdcType.getScale());
    }

    /**
     * <pre>
     * BIGINT UNSIGNED 列经 precise 模式后 RowData 位置为 DecimalData（全精度 BigDecimal），
     * BigIntGetter 的 DecimalData 分支不得用 longValue() 收敛——18446744073709551615
     * 会回绕成 -1（20261228-120104 e2e PROBE-G2 实证：目标端 decimal(20,0) 列 8/8 行=-1）。
     * 修复 = 返回 BigDecimal 由 sink setBigDecimal 绑定；普通 BIGINT 列（Long 值）走原 Number 分支恒等。
     * </pre>
     */
    @Test
    public void testBigIntGetterKeepFullPrecisionForDecimalData() {
        org.apache.flink.table.data.GenericRowData row
                = new org.apache.flink.table.data.GenericRowData(1);
        java.math.BigDecimal fullVal = new java.math.BigDecimal("18446744073709551615");
        row.setField(0, org.apache.flink.table.data.DecimalData.fromBigDecimal(fullVal, 20, 0));

        com.qlangtech.plugins.incr.flink.cdc.RowFieldGetterFactory.BigIntGetter getter
                = new com.qlangtech.plugins.incr.flink.cdc.RowFieldGetterFactory.BigIntGetter("big_un_c", 0);
        Object out = getter.getObject(row);

        assertEquals(java.math.BigDecimal.class, out.getClass());
        assertEquals(fullVal, out);
    }

    @Test
    public void testBigIntGetterLongValPassThrough() {
        org.apache.flink.table.data.GenericRowData row
                = new org.apache.flink.table.data.GenericRowData(1);
        row.setField(0, 9223372036854775807L);

        com.qlangtech.plugins.incr.flink.cdc.RowFieldGetterFactory.BigIntGetter getter
                = new com.qlangtech.plugins.incr.flink.cdc.RowFieldGetterFactory.BigIntGetter("big_c", 0);
        assertEquals(9223372036854775807L, getter.getObject(row));
    }
}
