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
}
