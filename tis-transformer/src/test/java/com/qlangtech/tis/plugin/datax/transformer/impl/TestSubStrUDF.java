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

import com.alibaba.datax.common.element.Record;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.util.impl.DefaultGroovyShellFactory;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.datax.transformer.jdbcprop.TargetColType;
import com.qlangtech.tis.plugin.ds.DataType;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * SubStrUDF 不继承 {@link CopyValUDF} 的 valTransform 属性（改继承
 * {@link AbstractToColumnUDFDefinition} 后 form 属性集、literia 均不得出现 valTransform）。
 *
 * @author: 百岁（baisui@qlangtech.com）
 **/
public class TestSubStrUDF {

    private static final String addedField = "new_field_added";
    private static final String userId = "user_id";

    /**
     * SubStrUDF（及其子类 DataMaskingUDF）的表单属性集：from/start/length/to（+子类自有字段），
     * 不得含 valTransform
     */
    @Test
    public void testDescriptorExcludeValTransform() {
        DefaultGroovyShellFactory.setInConsoleModule();

        assertFieldKeys(new SubStrUDF().getDescriptor()
                , Set.of("from", "start", "length", "to"), "SubStrUDF");
        assertFieldKeys(new DataMaskingUDF().getDescriptor()
                , Set.of("from", "start", "length", "to", "replaceChar"), "DataMaskingUDF");
    }

    private void assertFieldKeys(Descriptor descriptor, Set<String> expectKeys, String pluginName) {
        Map<String, ?> fieldProps = descriptor.getPropertyTypes();
        Assert.assertEquals("plugin:" + pluginName + " field props keys", expectKeys, fieldProps.keySet());
        Assert.assertFalse("plugin:" + pluginName + " shall not inherit valTransform"
                , fieldProps.containsKey("valTransform"));
    }

    /**
     * literia 恰 4 条：from/to/start/length，无 valTransform 项
     */
    @Test
    public void testLiteriaNoValTransformEntry() {
        SubStrUDF subStrUDF = this.createSubStrUDF();

        List<UDFDesc> literia = subStrUDF.getLiteria();
        Assert.assertEquals(4, literia.size());
        Set<String> literiaKeys = literia.stream() //
                .flatMap((d) -> d.getPairs().stream()) //
                .map((p) -> p.getName()) //
                .collect(Collectors.toSet());
        Assert.assertEquals(Set.of("from", "to", "start", "length"), literiaKeys);
    }

    /**
     * evaluate：截取 from 列字符串写入 to 列（length 即 StringUtils.substring 的 end 下标语义）
     */
    @Test
    public void testEvaluateSubstring() {
        SubStrUDF subStrUDF = this.createSubStrUDF();
        subStrUDF.start = 6;
        subStrUDF.length = 11;

        Record record = Mockito.mock(Record.class, Mockito.withSettings().name("record"));
        Mockito.when(record.getString(userId)).thenReturn("hello world");
        subStrUDF.evaluate(record);

        Mockito.verify(record).getString(userId);
        Mockito.verify(record, Mockito.times(1)).setString(addedField, "world");
        Mockito.verifyNoMoreInteractions(record);
    }

    private SubStrUDF createSubStrUDF() {
        SubStrUDF subStrUDF = new SubStrUDF();
        TargetColType typeCol = new TargetColType();
        VirtualTargetColumn virtualCol = new VirtualTargetColumn();
        virtualCol.name = addedField;
        typeCol.setTarget(virtualCol);
        typeCol.setType(DataType.createVarChar(32));
        subStrUDF.to = typeCol;
        subStrUDF.from = userId;
        subStrUDF.start = 0;
        subStrUDF.length = 4;
        return subStrUDF;
    }
}
