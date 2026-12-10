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
package com.qlangtech.tis.plugin.ontology;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.manage.common.Option;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Set;

/**
 * 纯函数级测试（不依赖 TIS runtime）：表候选组装、灰显选项线格式、宿主步骤数守卫。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class TestImportToOntologyFromDataSource {

    /**
     * 已导入的表 → DisabledTableOption（灰显），其余普通 Option，顺序保持输入序。
     */
    @Test
    public void testBuildTableOptionsMarksImportedAsDisabled() {
        List<Option> opts = ImportToOntologyStep2SelectTables
                .buildTableOptions(List.of("order_detail", "customer", "pay_flow"), Set.of("customer"));

        Assert.assertEquals(3, opts.size());

        Assert.assertEquals("order_detail", opts.get(0).getValue());
        Assert.assertTrue("未导入的表应是普通 Option", opts.get(0).getClass() == Option.class);

        Assert.assertTrue("已导入的表应灰显", opts.get(1) instanceof ImportToOntologyStep2SelectTables.DisabledTableOption);
        Assert.assertEquals("customer", opts.get(1).getValue());

        Assert.assertEquals("pay_flow", opts.get(2).getValue());
    }

    @Test
    public void testBuildTableOptionsEmptyImported() {
        List<Option> opts = ImportToOntologyStep2SelectTables
                .buildTableOptions(List.of("t1", "t2"), Set.of());
        Assert.assertEquals(2, opts.size());
        opts.forEach((o) -> Assert.assertFalse("无已导入表时不应有灰显项",
                o instanceof ImportToOntologyStep2SelectTables.DisabledTableOption));
    }

    /**
     * 灰显选项经 {@code Option.toJson} 序列化必须同时带 {@code disabled:true} 与
     * {@code value}（前端 nz-checkbox-group 读 {@code option.disabled} 灰显、
     * {@code track option.value} 保持行标识）。
     */
    @Test
    public void testDisabledOptionWireFormat() {
        List<Option> opts = ImportToOntologyStep2SelectTables
                .buildTableOptions(List.of("customer", "order_detail"), Set.of("customer"));
        com.alibaba.fastjson.JSONArray json = Option.toJson(opts);

        JSONObject customer = json.getJSONObject(0);
        Assert.assertEquals("customer", customer.getString(Option.KEY_LABEL));
        Assert.assertEquals("customer", customer.getString(Option.KEY_VALUE));
        Assert.assertEquals("已导入项必须灰显", Boolean.TRUE, customer.getBoolean("disabled"));

        JSONObject orderDetail = json.getJSONObject(1);
        Assert.assertEquals("order_detail", orderDetail.getString(Option.KEY_VALUE));
        Assert.assertNull("未导入项不带 disabled", orderDetail.getBoolean("disabled"));
    }

    /**
     * 宿主步骤数守卫：2 步合法，多一步少一步都拒绝。
     */
    @Test
    public void testSetStepsLengthGuard() {
        ImportToOntologyFromDataSource host = new ImportToOntologyFromDataSource();

        host.setSteps(new OneStepOfMultiSteps[]{
                new ImportToOntologyStep1SelectDb(), new ImportToOntologyStep2SelectTables()});

        try {
            host.setSteps(new OneStepOfMultiSteps[]{new ImportToOntologyStep1SelectDb()});
            Assert.fail("1 步应抛 IllegalStateException");
        } catch (IllegalStateException e) {
            // expected
        }

        try {
            host.setSteps(new OneStepOfMultiSteps[]{new ImportToOntologyStep1SelectDb(),
                    new ImportToOntologyStep2SelectTables(), new ImportToOntologyStep1SelectDb()});
            Assert.fail("3 步应抛 IllegalStateException");
        } catch (IllegalStateException e) {
            // expected
        }
    }

    @Test
    public void testSetStepsNullRejected() {
        ImportToOntologyFromDataSource host = new ImportToOntologyFromDataSource();
        try {
            host.setSteps(null);
            Assert.fail("null steps 应抛 NPE");
        } catch (NullPointerException e) {
            // expected
        }
    }

    /**
     * 上下文缺失场景（无 TIS runtime）：availableDbs / availableTables 必须安静返回，
     * 不抛异常——静态 ref 调用点炸链路是明令禁止的。返回值随环境变化（测试机可能有
     * 真实数据目录）：availableTables 无线程上下文恒为空；availableDbs 非空时元素必须是
     * 按名称排序的 Option。
     */
    @Test
    public void testStaticOptionGettersQuietWhenNoContext() {
        List<Option> dbs = ImportToOntologyStep1SelectDb.availableDbs();
        if (!dbs.isEmpty()) {
            for (int i = 1; i < dbs.size(); i++) {
                Assert.assertTrue("db 候选应按名称排序",
                        dbs.get(i - 1).getName().compareTo(dbs.get(i).getName()) <= 0);
            }
        }
        Assert.assertTrue(ImportToOntologyStep2SelectTables.availableTables().isEmpty());
    }
}
