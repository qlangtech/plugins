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
import com.google.common.collect.Lists;
import com.qlangtech.tis.datax.TimeFormat;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.AbstractValTransform;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.List;

/**
 * 将 date / datetime / timestamp 类型列值格式化成枚举选定格式的字符串。
 * <p>
 * 典型场景：拷贝 UDF（Copy Field）过程中把时间列格式化成 {@code yyyy-MM-dd} 等字符串写入虚拟列，
 * 供下游作为时间分区字段（如 Paimon {@code partitionPathFields}，支持按天/月/小时/ISO 周）使用。
 * <p>
 * 日期格式取值收敛为 {@link TimeFormat} 枚举（各常量中文说明随下拉候选 help 下发），
 * 避免用户手写格式串出错。运行期兼容两条执行链路的取值形态：batch DataX 路径
 * {@code Column}（{@link Column.Type#DATE}）、Flink 增量链路行内裸值
 * （{@link Date} / {@link LocalDate} / {@link LocalDateTime} 等），统一归一化成
 * {@link Date} 后交由 {@link TimeFormat#format(Date)}（JVM 默认时区）格式化；
 * varchar / int 等其他类型值一律抛 {@link IllegalStateException} 使同步任务失败
 * （配置期未做列类型校验，运行期是唯一防线）。
 *
 * @author: 百岁（baisui@qlangtech.com）
 * @create: 2026-12-14
 **/
public class DateTimeFormatValTransform extends AbstractValTransform {

    @FormField(ordinal = 0, type = FormFieldType.ENUM, validate = {Validator.require})
    public TimeFormat dateFormat;

    @Override
    public String transformToString(Object fromVal) {
        Date date = normalize(fromVal);
        if (date == null) {
            return null;
        }
        return this.getDateFormat().format(date);
    }

    /**
     * 原始值归一化为 {@link Date}（统一走 {@link TimeFormat#format(Date)} 的时区处理，
     * JVM 默认时区）；null 语义值（空列）返回 null 由调用方透传原值；
     * varchar / int 等非日期语义值抛异常
     */
    private Date normalize(Object fromVal) {
        if (fromVal instanceof Column col) {
            if (col.getType() == Column.Type.NULL) {
                return null;
            }
            if (col.getType() != Column.Type.DATE) {
                throw illegalType(fromVal);
            }
            return col.asDate();
        }
        if (fromVal instanceof Date date) {
            return date;
        }
        // Flink 增量链路行内裸值：LocalDate / LocalDateTime / Instant 等
        if (fromVal instanceof Instant instant) {
            return Date.from(instant);
        }
        if (fromVal instanceof LocalDateTime localDateTime) {
            return Date.from(localDateTime.atZone(TimeFormat.sysZoneId).toInstant());
        }
        if (fromVal instanceof LocalDate localDate) {
            return Date.from(localDate.atStartOfDay(TimeFormat.sysZoneId).toInstant());
        }
        // LocalTime 无日期语境，所有 TimeFormat 常量都含日期段，格式化无意义
        throw illegalType(fromVal);
    }

    private TimeFormat getDateFormat() {
        TimeFormat format = this.dateFormat;
        if (format == null) {
            throw new IllegalStateException("dateFormat can not be null");
        }
        return format;
    }

    private IllegalStateException illegalType(Object fromVal) {
        return new IllegalStateException("值转化[DateTime Format]要求 from 列为 date/datetime/timestamp 类型" //
                + "，实际值类型:" + fromVal.getClass().getName() + ",值:" + fromVal);
    }

    @Override
    public List<UDFDesc> getTransformLiteria() {
        TimeFormat format = this.getDateFormat();
        UDFDesc desc = new UDFDesc("dateFormat", format.name() + "(" + format.pattern + ")");
        return Lists.newArrayList(desc);
    }

    @TISExtension
    public static class DefaultDescriptor extends Descriptor<DateTimeFormatValTransform>
            implements DescriptorUseableShortComment {

        public DefaultDescriptor() {
            super();
        }

        @Override
        public String shortComment() {
            return "把 date/datetime/timestamp 列值格式化成枚举选定格式字符串（yyyy-MM-dd 等），可用作时间分区字段";
        }

        @Override
        public String getDisplayName() {
            return "DateTime Format";
        }
    }
}
