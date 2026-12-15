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

package com.qlangtech.tis.plugin.datax.transformer.impl;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.qlangtech.tis.common.utils.Assert;
import com.qlangtech.tis.datax.TimeFormat;
import com.qlangtech.tis.plugin.datax.transformer.OutputParameter;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.datax.transformer.impl.valtransform.DateTimeFormatValTransform;
import com.qlangtech.tis.plugin.datax.transformer.impl.valtransform.NoneValTransform;
import com.qlangtech.tis.plugin.datax.transformer.jdbcprop.TargetColType;
import com.qlangtech.tis.plugin.ds.DataType;
import org.apache.commons.collections.CollectionUtils;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Calendar;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.stream.Collectors;

/**
 * @author: 百岁（baisui@qlangtech.com）
 * @create: 2024-06-10 11:38
 **/
public class TestCopyValUDF extends BasicUDFDefinitionTest<CopyValUDF> {

    @Override
    protected OutParametersAndLiteriaAssert getOutParametersAndLiteriaAssert() {

        return new OutParametersAndLiteriaAssert() {
            @Override
            public void assertOutParameters(List<OutputParameter> outParameters) {
                Assert.assertTrue("outParameters"
                        , CollectionUtils.isEqualCollection(Collections.singletonList(addedField)
                                , outParameters.stream().map((p) -> p.getName()).collect(Collectors.toList())));
            }

            @Override
            public void assertLiteriaDesc(List<UDFDesc> literiaDesc) {
                Assert.assertNotNull("literiaDesc can not be null", literiaDesc);
                Assert.assertEquals(2, literiaDesc.size());
            }
        };
    }

    @Override
    protected CopyValUDF createTransformerUDF() {
        CopyValUDF cpValueUDF = new CopyValUDF();
        TargetColType typeCol = new TargetColType();
        VirtualTargetColumn virtualCol = new VirtualTargetColumn();
        virtualCol.name = addedField;
        typeCol.setTarget(virtualCol);
        typeCol.setType(DataType.createVarChar(32));
        cpValueUDF.to = typeCol;
        cpValueUDF.from = userId;
        return cpValueUDF;
    }

    @Test
    @Override
    public void testEvaluate() {
        CopyValUDF cpValueUDF = this.createTransformerUDF();

        Record record = Mockito.mock(Record.class, Mockito.withSettings().name("record"));
        Column usrIdCol = Mockito.mock(Column.class, Mockito.withSettings().name("userIdCol"));
        Mockito.when(record.getColumn(userId)).thenReturn(usrIdCol);
        cpValueUDF.evaluate(record);

        Mockito.verify(record).getColumn(userId);
        Mockito.verify(record, Mockito.times(1)).setColumn(addedField, usrIdCol);
    }

    /**
     * 设置了 DateTime Format 值转化：日期列被格式化后经 setString 写入 to 列
     */
    @Test
    public void testEvaluateWithDateTimeFormat() {
        CopyValUDF cpValueUDF = this.createTransformerUDF();
        DateTimeFormatValTransform transform = new DateTimeFormatValTransform();
        transform.dateFormat = TimeFormat.yyyy_MM_dd;
        cpValueUDF.valTransform = transform;

        Record record = Mockito.mock(Record.class, Mockito.withSettings().name("record"));
        Column usrIdCol = Mockito.mock(Column.class, Mockito.withSettings().name("userIdCol"));
        Mockito.when(usrIdCol.getType()).thenReturn(Column.Type.DATE);
        Mockito.when(usrIdCol.asDate()).thenReturn(new GregorianCalendar(2024, Calendar.JUNE, 10, 10, 30).getTime());
        Mockito.when(record.getColumn(userId)).thenReturn(usrIdCol);
        cpValueUDF.evaluate(record);

        Mockito.verify(record).getColumn(userId);
        Mockito.verify(record, Mockito.times(1)).setString(addedField, "2024-06-10");
    }

    /**
     * from 列取值为空（null）→ 走原值拷贝路径透传，不走值转化
     */
    @Test
    public void testEvaluateNullFromValPassthrough() {
        CopyValUDF cpValueUDF = this.createTransformerUDF();
        DateTimeFormatValTransform transform = new DateTimeFormatValTransform();
        transform.dateFormat = TimeFormat.yyyy_MM_dd;
        cpValueUDF.valTransform = transform;

        Record record = Mockito.mock(Record.class, Mockito.withSettings().name("record"));
        Mockito.when(record.getColumn(userId)).thenReturn(null);
        cpValueUDF.evaluate(record);

        Mockito.verify(record, Mockito.times(1)).setColumn(addedField, null);
    }

    /**
     * 空值列（NULL Column）→ 转化结果为 null，与原值拷贝同路径透传
     */
    @Test
    public void testEvaluateNullColumnTypePassthrough() {
        CopyValUDF cpValueUDF = this.createTransformerUDF();
        DateTimeFormatValTransform transform = new DateTimeFormatValTransform();
        transform.dateFormat = TimeFormat.yyyy_MM_dd;
        cpValueUDF.valTransform = transform;

        Record record = Mockito.mock(Record.class, Mockito.withSettings().name("record"));
        Column usrIdCol = Mockito.mock(Column.class, Mockito.withSettings().name("userIdCol"));
        Mockito.when(usrIdCol.getType()).thenReturn(Column.Type.NULL);
        Mockito.when(record.getColumn(userId)).thenReturn(usrIdCol);
        cpValueUDF.evaluate(record);

        Mockito.verify(record, Mockito.times(1)).setColumn(addedField, usrIdCol);
    }

    /**
     * 设置了值转化后 literia 追加一条 valTransform 描述
     */
    @Test
    public void testLiteriaWithTransform() {
        CopyValUDF cpValueUDF = this.createTransformerUDF();
        DateTimeFormatValTransform transform = new DateTimeFormatValTransform();
        transform.dateFormat = TimeFormat.yyyy_MM_dd;
        cpValueUDF.valTransform = transform;

        List<UDFDesc> literia = cpValueUDF.getLiteria();
        Assert.assertEquals(3, literia.size());
    }

    /**
     * 默认 none（空操作）不追加 literia 项（与「未设置」形态一致）
     */
    @Test
    public void testLiteriaWithNoneExcluded() {
        CopyValUDF cpValueUDF = this.createTransformerUDF();
        cpValueUDF.valTransform = new NoneValTransform();

        List<UDFDesc> literia = cpValueUDF.getLiteria();
        Assert.assertEquals(2, literia.size());
    }

    /**
     * XStream 旧数据反序列化缺 valTransform 元素时字段为 null（unsafe provider 不执行字段初始化器），
     * readResolve 必须兜底为 none，保证 evaluate 恒有明确形态
     */
    @Test
    public void testReadResolveDefaultsNone() throws Exception {
        CopyValUDF cpValueUDF = this.createTransformerUDF();
        cpValueUDF.valTransform = null;

        java.lang.reflect.Method readResolve = CopyValUDF.class.getDeclaredMethod("readResolve");
        readResolve.setAccessible(true);
        CopyValUDF resolved = (CopyValUDF) readResolve.invoke(cpValueUDF);

        Assert.assertTrue("valTransform shall default to NoneValTransform" //
                , resolved.valTransform instanceof NoneValTransform);
    }

    @Override
    protected Class<CopyValUDF> getPluginClass() {
        return CopyValUDF.class;
    }
}
