/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a copy of the
 * License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.qlangtech.tis.plugin.ontology;

import com.qlangtech.tis.TIS;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.impl.PropertyType;
import com.qlangtech.tis.manage.common.CenterResource;
import com.qlangtech.tis.manage.common.HttpUtils;
import com.qlangtech.tis.plugin.ontology.chatbi.ExecutionModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.AutoModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.PipelineModeConfig;
import com.qlangtech.tis.plugin.ontology.chatbi.config.ReactModeConfig;
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * 07a §8.1 TestExecutionModeDescriptors：三子类 descriptor 注册齐备（候选 3 项）、
 * dftVal 匹配 displayName、default 工厂物化完整子树、AutoModeConfig 继承字段渲染
 * （对应 07a §3.2 硬规则 1/3/4 的静默失效点；spike
 * {@code TestExecutionModeSpikeConcreteExtendsConcrete} 的生产版镜像）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/11
 */
public class TestExecutionModeDescriptors {

    @Before
    public void setUp() throws Exception {
        CenterResource.setNotFetchFromCenterRepository();
        HttpUtils.addMockGlobalParametersConfig();
    }

    private static final String IMPL_PIPELINE = PipelineModeConfig.class.getName();
    private static final String IMPL_REACT = ReactModeConfig.class.getName();
    private static final String IMPL_AUTO = AutoModeConfig.class.getName();

    /**
     * 硬规则 3：descriptor 注册一个不能漏——按抽象基类枚举时三候选齐全
     * （{@code DescriptorExtensionList._load} 的 isAssignableFrom 判定，
     * 父类 React 与子类 Auto 同时注册，spike 已验证机制）。
     */
    @Test
    public void testThreeCandidatesAllRegistered() {
        List<Descriptor> descs = TIS.get().getDescriptorList(ExecutionModeConfig.class)
                .stream().collect(Collectors.toList());
        List<String> impls = descs.stream().map((d) -> d.clazz.getName()).sorted().collect(Collectors.toList());
        assertEquals("候选恰好 3 项（Pipeline/ReAct/Auto），实际：" + impls, 3, impls.size());
        assertTrue(impls.contains(IMPL_PIPELINE));
        assertTrue(impls.contains(IMPL_REACT));
        assertTrue(impls.contains(IMPL_AUTO));
    }

    /**
     * 硬规则 1：default 工厂物化完整子树——AutoModeConfig 实例预算三参数全非 null
     * （getter 兜底生效）。
     */
    @Test
    public void testDefaultFactoryMaterializedSubtree() {
        EnableChatBI enableChatBI = new EnableChatBI();
        // 反射调私有 default 工厂（物化完整子树约定的锚点验证）
        try {
            var method = EnableChatBI.class.getDeclaredMethod("createDefaultExecutionModeConfig");
            method.setAccessible(true);
            AutoModeConfig config = (AutoModeConfig) method.invoke(enableChatBI);
            assertNotNull(config);
            assertEquals("maxAgentTurns 物化", 6, config.getMaxAgentTurns());
            assertEquals("maxSqlRuns 物化", 5, config.getMaxSqlRuns());
            assertEquals("observationMaxChars 物化", 8000, config.getObservationMaxChars());
        } catch (Exception e) {
            throw new IllegalStateException("default factory shall exist", e);
        }
    }

    /**
     * 硬规则 4（生产版）：AutoModeConfig extends ReactModeConfig 的预算字段沿继承链渲染——
     * Auto 子类的 buildPropertyTypes 含三个预算字段（json 父→子合并）。
     */
    @Test
    public void testAutoModeInheritsBudgetFields() {
        java.util.Map<String, com.qlangtech.tis.extension.IPropertyType> props =
                PropertyType.buildPropertyTypes(java.util.Optional.empty(), AutoModeConfig.class);
        assertNotNull("maxAgentTurns 须沿继承链渲染", props.get("maxAgentTurns"));
        assertNotNull("maxSqlRuns 须沿继承链渲染", props.get("maxSqlRuns"));
        assertNotNull("observationMaxChars 须沿继承链渲染", props.get("observationMaxChars"));
    }

    /**
     * modeToken 协议字段（SSE/trace 07a §3.7）：三子类各回正确 token。
     */
    @Test
    public void testModeTokens() {
        assertEquals("pipeline", new PipelineModeConfig().modeToken());
        assertEquals("react", new ReactModeConfig().modeToken());
        assertEquals("auto", new AutoModeConfig().modeToken());
    }
}
