package com.qlangtech.tis.plugin.ontology.workshop;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.plugin.IHomePageEntryContributor;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopPage;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;

/**
 * 首页入口项投影（{@link WorkshopModule#toHomePageEntry} / {@link WorkshopModule#isShowInHomePage()}）的单元测试。
 *
 * <p>只测纯逻辑：不碰 store / 不做 I/O（{@code toHomePageEntry} 在 TIS.get() 为 null 的
 * 非运行时上下文里跳过 ensureWorkshopData，直接用字段现值，与 readResolve 同一判据）。
 */
public class TestWorkshopWelcomeList {

    private static WorkshopPage page(String id, Integer sortOrder) {
        WorkshopPage page = new WorkshopPage();
        page.id = id;
        page.name = "page-" + id;
        page.sortOrder = sortOrder;
        return page;
    }

    private static WorkshopModule module(Boolean showInHomePage, WorkshopPage... pages) {
        WorkshopModule module = new WorkshopModule();
        module.name = "demo";
        module.description = "演示模块";
        module.showInHomePage = showInHomePage;
        module.pages = new ArrayList<>(Arrays.asList(pages));
        return module;
    }

    /**
     * 有页面时 URL 追加首页段：pages[0] 按 sortOrder 升序取，即「默认页恒 pages[0]」的约定。
     */
    @Test
    public void entryUrlPinsDefaultPageBySortOrder() {
        WorkshopPage first = page("id-first", 1);
        WorkshopPage second = page("id-second", 0);
        WorkshopModule module = module(Boolean.TRUE, first, second);

        IHomePageEntryContributor.Entry entry = module.toHomePageEntry("falcon");
        Assert.assertNotNull(entry);
        Assert.assertEquals("/ontology/falcon/workshop/demo/page/id-second", entry.url());
        Assert.assertEquals("demo", entry.name());
        Assert.assertEquals("falcon", entry.domain());
        Assert.assertEquals("演示模块", entry.description());
    }

    /**
     * 无页面时回落裸 URL —— 前端裸 URL 渲染默认页。
     */
    @Test
    public void entryUrlFallsBackToBareModulePathWithoutPages() {
        WorkshopModule module = module(Boolean.TRUE);
        module.pages = new ArrayList<>(Collections.emptyList());

        IHomePageEntryContributor.Entry entry = module.toHomePageEntry("falcon");
        Assert.assertNotNull(entry);
        Assert.assertEquals("/ontology/falcon/workshop/demo", entry.url());
    }

    /**
     * 开关关闭不贡献入口项。
     */
    @Test
    public void switchOffContributesNothing() {
        Assert.assertNull(module(Boolean.FALSE, page("id-1", 0)).toHomePageEntry("falcon"));
    }

    /**
     * name 是 URL 的寻址段，缺失时不产出半残的入口项。
     */
    @Test
    public void blankNameContributesNothing() {
        WorkshopModule module = module(Boolean.TRUE, page("id-1", 0));
        module.name = "";
        Assert.assertNull(module.toHomePageEntry("falcon"));
    }

    /**
     * 存量模块 XML 里没有 showInHomePage 元素（XStream 反序列化为 null），按默认「展示」处理。
     */
    @Test
    public void legacyModuleWithoutFieldDefaultsToShow() {
        Assert.assertTrue(module(null, page("id-1", 0)).isShowInHomePage());
        Assert.assertNotNull(module(null, page("id-1", 0)).toHomePageEntry("falcon"));
        Assert.assertTrue(module(Boolean.TRUE, page("id-1", 0)).isShowInHomePage());
        Assert.assertFalse(module(Boolean.FALSE, page("id-1", 0)).isShowInHomePage());
    }

    /**
     * 线格式：get_user_info bizresult.homePageEntries 的每一项就是 Entry.toJSON()。
     */
    @Test
    public void entryWireShape() {
        JSONObject json = module(Boolean.TRUE, page("id-1", 0)).toHomePageEntry("falcon").toJSON();
        Assert.assertEquals("demo", json.getString("name"));
        Assert.assertEquals("falcon", json.getString("domain"));
        Assert.assertEquals("演示模块", json.getString("description"));
        Assert.assertEquals("/ontology/falcon/workshop/demo/page/id-1", json.getString("url"));
        Assert.assertEquals(4, json.size());
    }
}
