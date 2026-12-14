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
package com.qlangtech.tis.plugin.datax.transformer.impl.valtransform;

import com.alibaba.datax.common.element.Column;
import com.qlangtech.tis.datax.TimeFormat;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Calendar;
import java.util.GregorianCalendar;

/**
 * @author: 百岁（baisui@qlangtech.com）
 * @create: 2026-12-14
 **/
public class TestDateTimeFormatValTransform {

    private DateTimeFormatValTransform createTransform(TimeFormat format) {
        DateTimeFormatValTransform transform = new DateTimeFormatValTransform();
        transform.dateFormat = format;
        return transform;
    }

    private Column mockDateColumn(Calendar calendar) {
        Column col = Mockito.mock(Column.class, Mockito.withSettings().name("dateCol"));
        Mockito.when(col.getType()).thenReturn(Column.Type.DATE);
        Mockito.when(col.asDate()).thenReturn(calendar.getTime());
        return col;
    }

    @Test
    public void testFormatDateColumn() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.yyyy_MM_dd);
        Column col = mockDateColumn(new GregorianCalendar(2024, Calendar.JUNE, 10, 10, 30));

        Assert.assertEquals("2024-06-10", transform.transformToString(col));
    }

    @Test
    public void testFormatDateTimePattern() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.yyyyMMdd_HH_mm_ss);
        Column col = mockDateColumn(new GregorianCalendar(2024, Calendar.JUNE, 10, 10, 30, 20));

        Assert.assertEquals("2024-06-10 10:30:20", transform.transformToString(col));
    }

    /**
     * ISO 周格式：年边界（2024-12-30 属 2025-W01）正确
     */
    @Test
    public void testFormatISOWeek() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.ISO_Week);
        Column col = mockDateColumn(new GregorianCalendar(2024, Calendar.DECEMBER, 30));

        Assert.assertEquals("2025-W01", transform.transformToString(col));

        Column col2 = mockDateColumn(new GregorianCalendar(2026, Calendar.DECEMBER, 14));
        Assert.assertEquals("2026-W51", transform.transformToString(col2));
    }

    /**
     * 按月格式
     */
    @Test
    public void testFormatMonth() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.yyyy_MM);
        Column col = mockDateColumn(new GregorianCalendar(2024, Calendar.JUNE, 10));

        Assert.assertEquals("2024-06", transform.transformToString(col));
    }

    @Test
    public void testFormatLocalDateTime() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.yyyyMMdd_HH_mm_ss);

        Assert.assertEquals("2024-06-10 10:30:20" //
                , transform.transformToString(LocalDateTime.of(2024, 6, 10, 10, 30, 20)));
    }

    @Test
    public void testFormatLocalDate() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.yyyy_MM_dd);

        Assert.assertEquals("2024-06-10", transform.transformToString(LocalDate.of(2024, 6, 10)));
    }

    @Test
    public void testFormatInstant() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.yyyy_MM_dd);

        Instant instant = new GregorianCalendar(2024, Calendar.JUNE, 10, 10, 30).getTime().toInstant();
        Assert.assertEquals("2024-06-10", transform.transformToString(instant));
    }

    @Test
    public void testNullColumnTypeReturnNull() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.yyyy_MM_dd);
        Column col = Mockito.mock(Column.class, Mockito.withSettings().name("nullCol"));
        Mockito.when(col.getType()).thenReturn(Column.Type.NULL);

        Assert.assertNull(transform.transformToString(col));
    }

    @Test(expected = IllegalStateException.class)
    public void testStringValRejected() {
        createTransform(TimeFormat.yyyy_MM_dd).transformToString("2024-06-10");
    }

    @Test(expected = IllegalStateException.class)
    public void testLongValRejected() {
        // int/bigint 列运行期是 Long 值，与 epoch millis 有歧义，一律拒绝
        createTransform(TimeFormat.yyyy_MM_dd).transformToString(1717998600000L);
    }

    @Test(expected = IllegalStateException.class)
    public void testLongTypeColumnRejected() {
        DateTimeFormatValTransform transform = createTransform(TimeFormat.yyyy_MM_dd);
        Column col = Mockito.mock(Column.class, Mockito.withSettings().name("longCol"));
        Mockito.when(col.getType()).thenReturn(Column.Type.LONG);

        transform.transformToString(col);
    }

    /**
     * LocalTime 无日期语境，所有 TimeFormat 常量都含日期段，必须拒绝
     */
    @Test(expected = IllegalStateException.class)
    public void testLocalTimeRejected() {
        createTransform(TimeFormat.yyyy_MM_dd).transformToString(LocalTime.of(10, 30));
    }

    /**
     * 全常量冒烟：每个 TimeFormat 常量的 pattern 都能对完整 Date 正常格式化
     * （枚举类加载期已编译 pattern，这里兜底 format 期行为，防未来新增常量引入坏格式）
     */
    @Test
    public void testAllTimeFormatConstantsFormatable() {
        java.util.Date sample = new GregorianCalendar(2024, Calendar.JUNE, 10, 10, 30, 20).getTime();
        for (TimeFormat format : TimeFormat.values()) {
            Assert.assertNotNull(format.name() + " format failed", format.format(sample));
        }
    }
}
