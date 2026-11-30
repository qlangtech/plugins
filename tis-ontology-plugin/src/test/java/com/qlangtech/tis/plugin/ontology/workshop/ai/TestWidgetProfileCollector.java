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
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WidgetProfile;
import com.qlangtech.tis.plugin.workshop.widget.IWorkshopWidget;
import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.PartialSettedPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.Objects;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.KEY_WORKSHOP;
import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * step-08: WidgetProfileCollector 测试。
 *
 * <p>依赖 TIS 运行期（{@code TIS.get().getDescriptorList(IWorkshopWidget.class)}），
 * 不可达时整条 Assume 跳过；SELECTABLE 字段的 descriptor 构造需要线程上下文
 * （step-07 同款铺设）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestWidgetProfileCollector {

    private static final String AI_TEST_DOMAIN = "ai_test_domain";
    private static final String AI_TEST_MODULE = "ai_test_module";

    private static boolean tisDescriptorReachable() {
        try {
            TIS tis = TIS.get();
            return tis != null //
                    && !Objects.requireNonNull(tis.getDescriptorList(IWorkshopWidget.class)).isEmpty();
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
    public void testCollectNonEmptyAndMatchesDescriptorCount() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        DescriptorExtensionList<IWorkshopWidget, Descriptor<IWorkshopWidget>> descriptors =
                TIS.get().getDescriptorList(IWorkshopWidget.class);

        WidgetProfileCollector collector = new WidgetProfileCollector();
        List<WidgetProfile> profiles = collector.collect();

        assertFalse("profiles 应非空", profiles.isEmpty());
        assertEquals("条目数应与 @TISExtension 的 widget descriptor 数一致",
                descriptors.size(), profiles.size());
    }

    @Test
    public void testObjectTableProfile() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        WidgetProfileCollector collector = new WidgetProfileCollector();
        WidgetProfile profile = findProfile(collector.collect(),
                "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget");

        assertNotNull("ObjectTableWidget 应在列", profile);
        assertEquals("分类应为 core-display", "core-display", profile.category());
        assertEquals("displayName 应为 Object Table", "Object Table", profile.displayName());
        assertTrue("impl 应为 FQCN", profile.widgetType().endsWith("ObjectTableWidget"));
    }

    @Test
    public void testFilterListCategory() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        WidgetProfileCollector collector = new WidgetProfileCollector();
        WidgetProfile profile = findProfile(collector.collect(),
                "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.FilterListWidget");

        assertNotNull("FilterListWidget 应在列", profile);
        assertEquals("分类应为 filtering", "filtering", profile.category());
    }

    @Test
    public void testCategoryCoverage() {
        Assume.assumeTrue("当前环境未初始化 TIS，descriptor 扫描不可达，跳过", tisDescriptorReachable());

        WidgetProfileCollector collector = new WidgetProfileCollector();
        List<WidgetProfile> profiles = collector.collect();

        for (WidgetProfile profile : profiles) {
            assertTrue("category 不应为空: " + profile.widgetType(),
                    profile.category() != null && !profile.category().isEmpty());
            assertTrue("displayName 不应为空: " + profile.widgetType(),
                    profile.displayName() != null && !profile.displayName().isEmpty());
        }
        // 每个分类的合法值域（WorkShopWidgetCategory.val）
        List<String> legalCategories = List.of("core-display", "visualization", "filtering",
                "event-navigation", "groovy-script", "custom");
        for (WidgetProfile profile : profiles) {
            assertTrue("category 应在合法值域内: " + profile.category() + " (" + profile.widgetType() + ")",
                    legalCategories.contains(profile.category()));
        }
        // 带按钮类目的关键 widget 存在（v3.1 Action 绑定的消费方）
        assertNotNull(findProfile(profiles,
                "com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ButtonGroupWidget"));
    }

    @Test
    public void testToPromptSection() {
        WidgetProfileCollector collector = new WidgetProfileCollector();
        List<WidgetProfile> profiles = List.of(
                new WidgetProfile("com.example.TableWidget", "Object Table", "core-display", "以表格形式展示对象列表"),
                new WidgetProfile("com.example.ChartWidget", "Chart XY", "visualization", ""),
                new WidgetProfile("com.example.FilterWidget", "Filter List", "filtering", "提供多条件筛选"));

        String section = collector.toPromptSection(profiles);

        assertTrue("应含 core-display 分组", section.contains("### core-display"));
        assertTrue("应含 visualization 分组", section.contains("### visualization"));
        assertTrue("应含 filtering 分组", section.contains("### filtering"));
        assertTrue("应含 impl 键", section.contains("`com.example.TableWidget`"));
        assertTrue("有说明的条目应展示说明", section.contains("以表格形式展示对象列表"));
        assertFalse("空说明不应产生说明行", section.contains("说明: \n"));
        assertTrue("应附 schema 工具指引", section.contains("get_widget_schema(impl)"));
    }

    private static WidgetProfile findProfile(List<WidgetProfile> profiles, String implFqcn) {
        return profiles.stream()
                .filter((p) -> p.widgetType().equals(implFqcn))
                .findFirst().orElse(null);
    }
}
