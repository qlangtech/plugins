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

package com.qlangtech.tis.plugins.incr.flink.cdc.mysql;

import io.debezium.connector.mysql.MySqlConnectorConfig;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * 锁定 BIGINT UNSIGNED 全精度通道所依赖的 Debezium 契约（20261228-094832 e2e 定案）：
 * <p>
 * {@code bigint.unsigned.handling.mode} 默认 'long'——BIGINT UNSIGNED 在 Debezium
 * 读 binlog 时就按 Long 表示，超出 signed long 的值（18446744073709551615）在源头
 * 即回绕成 -1，下游任何转换无从挽回。FlinkCDCMysqlSourceFunction 因此显式设 'precise'。
 * 这两条断言在 Debezium 升级/换 fork 时守护选项名与取值字面量不漂移。
 */
public class TestDebeziumUnsignedHandlingMode {

    @Test
    public void bigIntUnsignedHandlingModeOptionNameStable() {
        assertEquals("bigint.unsigned.handling.mode",
                MySqlConnectorConfig.BIGINT_UNSIGNED_HANDLING_MODE.name());
    }

    @Test
    public void preciseModeValueLiteral() {
        assertEquals("precise",
                MySqlConnectorConfig.BigIntUnsignedHandlingMode.PRECISE.getValue());
    }
}
