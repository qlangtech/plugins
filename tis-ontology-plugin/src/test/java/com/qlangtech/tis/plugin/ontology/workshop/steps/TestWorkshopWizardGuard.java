package com.qlangtech.tis.plugin.ontology.workshop.steps;

import com.qlangtech.tis.util.IPluginContext;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;

/**
 * step-22：向导「真保存」守卫（{@code isNoStoreMeta}/{@code isRealSaveRequest}）测试。
 *
 * <p>锚点（双层 plugin meta 模型，见 {@code WorkshopAIGeneratePreviewStep#isNoStoreMeta}）：
 * <ul>
 *   <li>向导步骤保存 / 最终提交：URL {@code plugin=noStore:require}（路由层）→
 *       {@code pluginContext.getPluginMeta()} 解析出 noStore → true；</li>
 *   <li>编辑框回填渲染（do_get_manipuldate_plugin）：URL {@code plugin=ontology-domain:...}
 *       （域层）→ false；</li>
 *   <li>注意 POST body 的 {@code manipulatePluginMeta} 恒为域 meta（ontology-domain），
 *       与守卫无关 —— 曾因错读该层导致守卫恒 false、AI 生成被静默跳过。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/9
 */
public class TestWorkshopWizardGuard {

    private static IPluginContext mockContextOf(String pluginParam) {
        IPluginContext pluginContext = Mockito.mock(IPluginContext.class);
        Mockito.when(pluginContext.getPluginMeta())
                .thenReturn(List.of(UploadPluginMeta.parse(pluginParam)));
        return pluginContext;
    }

    @Test
    public void testWizardStepSaveIsRealSave() {
        Assert.assertTrue("URL plugin=noStore（路由层）应判为真保存",
                WorkshopAIGeneratePreviewStep.isNoStoreMeta(mockContextOf("noStore:require")));
    }

    @Test
    public void testDomainMetaIsNotRealSave() {
        Assert.assertFalse("URL plugin=域 meta（编辑回填渲染链）应判为非保存",
                WorkshopAIGeneratePreviewStep.isNoStoreMeta(
                        mockContextOf("ontology-domain:require,ontology_test2")));
    }

    @Test
    public void testIsRealSaveRequestDelegates() {
        Assert.assertTrue(WorkshopAIGeneratePromptStep.isRealSaveRequest(mockContextOf("noStore:require")));
        Assert.assertFalse(WorkshopAIGeneratePromptStep.isRealSaveRequest(
                mockContextOf("ontology-domain:require,ontology_test2")));
    }

    @Test
    public void testGetPluginMetaFailureFallsBackToFalse() {
        IPluginContext pluginContext = Mockito.mock(IPluginContext.class);
        Mockito.when(pluginContext.getPluginMeta()).thenThrow(new IllegalStateException("no plugin param"));
        Assert.assertFalse("取路由 meta 失败（如无 plugin 参数的请求）应安全回退 false",
                WorkshopAIGeneratePromptStep.isRealSaveRequest(pluginContext));
    }
}
