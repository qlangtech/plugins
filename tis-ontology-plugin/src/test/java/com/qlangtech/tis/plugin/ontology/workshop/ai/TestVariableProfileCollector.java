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
package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.DescriptorExtensionList;
import com.qlangtech.tis.manage.common.Config;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.VariableProfile;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * step-09: VariableProfileCollector 测试。
 *
 * <p>依赖 TIS 运行期；SELECTABLE 候选构建需要线程上下文（step-07 同款铺设）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestVariableProfileCollector {

    private static final String AI_TEST_DOMAIN = "ai_test_domain";
    private static final String AI_TEST_MODULE = "ai_test_module";

    private static final String OBJECT_SET_IMPL //
            = "com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable";
    private static final String FILTER_IMPL //
            = "com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetFilterVariable";
    private static final String TIME_SERIES_IMPL //
            = "com.qlangtech.tis.plugin.ontology.workshop.model.variable.TimeSeriesSetVariable";

    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            return tis != null //
                    && !Objects.requireNonNull(tis.getDescriptorList(WorkshopVariable.class)).isEmpty();
        } catch (Throwable t) {
            return false;
        }
    }

    @Before
    public void setUp() {
        if (!tisDescriptorReachable()) {
            return;
        }
        PartialSettedPluginContext pluginContext = new PartialSettedPluginContext();
        DefaultContext turbieContext = new DefaultContext();
        UploadPluginMeta.putPluginMeta(turbieContext, UploadPluginMeta.parse("widget:require,"
                + NAME_ONTOLOGY_DOMAIN + "_" + AI_TEST_DOMAIN
                + "," + KEY_WORKSHOP + "_" + AI_TEST_MODULE));
        pluginContext.setContext(turbieContext);
        pluginContext.setLoginUser(() -> Config.ADMIN_NAME);
        IPluginContext.setPluginContext(pluginContext);
    }

    @After
    public void cleanUp() {
        IPluginContext.setPluginContext(null);
    }

    @Test
    public void testCollectCoversAllVariableTypes() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        VariableProfileCollector collector = new VariableProfileCollector();
        List<VariableProfile> profiles = collector.collect();

        assertFalse("profiles 应非空", profiles.isEmpty());

        // 12 个 VariableType 常量每个都有对应 profile，无缺漏
        Set<VariableType> collectedTypes = profiles.stream()
                .map(VariableProfile::variableType)
                .collect(Collectors.toSet());
        EnumSet<VariableType> allTypes = EnumSet.allOf(VariableType.class);
        assertEquals("每个 VariableType 常量都应有对应 profile",
                allTypes, EnumSet.copyOf(collectedTypes));
    }

    @Test
    public void testNoDuplicateTypes() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        VariableProfileCollector collector = new VariableProfileCollector();
        Map<VariableType, List<VariableProfile>> grouped =
                VariableProfileCollector.groupByType(collector.collect());

        for (Map.Entry<VariableType, List<VariableProfile>> entry : grouped.entrySet()) {
            assertEquals("VariableType " + entry.getKey() + " 不应有两个 descriptor 映射",
                    1, entry.getValue().size());
        }
    }

    @Test
    public void testKeyTypes() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        VariableProfileCollector collector = new VariableProfileCollector();
        Map<String, VariableProfile> byImpl = collector.collect().stream()
                .collect(Collectors.toMap(VariableProfile::impl, (p) -> p));

        VariableProfile objectSet = byImpl.get(OBJECT_SET_IMPL);
        assertNotNull("ObjectSetVariable 应在列", objectSet);
        assertEquals(VariableType.OBJECT_SET, objectSet.variableType());

        VariableProfile filter = byImpl.get(FILTER_IMPL);
        assertNotNull("ObjectSetFilterVariable 应在列", filter);
        assertEquals(VariableType.OBJECT_SET_FILTER, filter.variableType());

        VariableProfile timeSeries = byImpl.get(TIME_SERIES_IMPL);
        assertNotNull("TimeSeriesSetVariable 应在列", timeSeries);
        assertEquals(VariableType.TIME_SERIES_SET, timeSeries.variableType());

        // displayName 是 descriptor 的中文展示名（如「对象集合变量」），非空
        assertTrue("displayName 应非空: " + objectSet.displayName(),
                objectSet.displayName() != null && !objectSet.displayName().isEmpty());
        // description 来自 BasicDescriptor.shortComment()（"xx类型参数"），非空
        assertTrue("description 应来自 shortComment: " + objectSet.description(),
                objectSet.description() != null && !objectSet.description().isEmpty());
    }

    @Test
    public void testToPromptSection() {
        VariableProfileCollector collector = new VariableProfileCollector();
        List<VariableProfile> profiles = List.of(
                new VariableProfile(OBJECT_SET_IMPL, VariableType.OBJECT_SET, "对象集合变量", "对象集合类型参数"),
                new VariableProfile("com.example.StringVariable", VariableType.STRING, "字符串变量", ""));

        String section = collector.toPromptSection(profiles);

        assertTrue("应含 impl 键", section.contains("`" + OBJECT_SET_IMPL + "`"));
        assertTrue("应含 displayName", section.contains("对象集合变量"));
        assertTrue("有说明的条目应展示说明", section.contains("对象集合类型参数"));
        assertFalse("空说明不应产生说明行", section.contains("说明: \n"));
        // 关键类型绑定角色说明（step-15 校验规则表同源事实）
        assertTrue("应含 OBJECT_SET 绑定角色", section.contains("OBJECT_SET：对象集合"));
        assertTrue("应含 TIME_SERIES_SET 绑定角色", section.contains("TIME_SERIES_SET：时间序列"));
        assertTrue("应含 OBJECT_SET_FILTER 绑定角色", section.contains("OBJECT_SET_FILTER：过滤条件"));
        assertTrue("应附 schema 工具指引", section.contains("get_variable_schema(impl)"));
    }

    /** descriptor 非法形态（非 BasicDescriptor）硬报错，不静默跳过 */
    @Test
    public void testCollectRequiresBasicDescriptor() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        // 当前扩展点全部是 BasicDescriptor 子类——此断言钉住这一事实
        DescriptorExtensionList<WorkshopVariable, Descriptor<WorkshopVariable>> descriptors =
                TIS.get().getDescriptorList(WorkshopVariable.class);
        for (Descriptor<WorkshopVariable> desc : descriptors) {
            assertTrue("descriptor 应全部继承 BasicDescriptor: " + desc.getClass().getName(),
                    desc instanceof WorkshopVariable.BasicDescriptor);
        }

        // collect() 在正常环境下不抛
        VariableProfileCollector collector = new VariableProfileCollector();
        assertFalse(collector.collect().isEmpty());
    }
}
