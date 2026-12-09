package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.IPropertyType;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.ds.CMeta;
import com.qlangtech.tis.plugin.ds.ElementCreatorFactory;
import com.qlangtech.tis.plugin.ds.ViewContent;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.WorkshopDraftItem;
import com.qlangtech.tis.plugin.ontology.workshop.steps.WorkshopAIGeneratePreviewStep;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.DescriptorsJSON;
import org.apache.commons.collections.CollectionUtils;

import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;

/**
 * Workshop AI 生成向导（step-22）：Step3 预览 tuplelist 字段的元素装配器，
 * 照 Infer 流程 {@code BaseInferenceParseCreatorFactory} 的形状。
 *
 * <ul>
 *   <li><b>POST 侧</b>：最终提交回传的预览行（含勾选否决后的 {@code selected} 态）
 *       经 {@link #parsePostMCols} 重建 {@link WorkshopDraftItem} 实例 —— 勾选状态
 *       由此回到服务端（宿主 {@code afterManipuldateProcess} 据此算 skipIds）。</li>
 *   <li><b>GET 侧</b>：{@link #appendExternalJsonProp} 向字段 enum 载荷注入
 *       {@code draftItems}（注册器当前全量条目）+ {@code impl}（前端 SSE/重跑请求的
 *       impl 参数）+ {@code ontology}（domain）—— 前端预览组件首屏数据源。</li>
 * </ul>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class WorkshopDraftItemCreatorFactory implements ElementCreatorFactory<WorkshopDraftItem> {

    @Override
    public CMeta.ParsePostMCols<WorkshopDraftItem> parsePostMCols(IPropertyType propertyType
            , IControlMsgHandler msgHandler, Context context, String keyColsMeta, JSONArray targetCols) {
        CMeta.ParsePostMCols<WorkshopDraftItem> mCols = new CMeta.ParsePostMCols<>();
        if (CollectionUtils.isEmpty(targetCols)) {
            return mCols;
        }
        for (Object c : targetCols) {
            if (c instanceof JSONObject col) {
                // POST JSON 中没有 selected 字段视为"默认选中"（parse 内口径）
                mCols.writerCols.add(WorkshopDraftItem.parse(col));
            } else {
                throw new IllegalStateException("type of c:" + c.getClass().getName()
                        + " must be " + JSONObject.class.getName());
            }
        }
        return mCols;
    }

    @Override
    public String getTuplesKey() {
        return "_draftItems";
    }

    @Override
    public void appendExternalJsonProp(IPropertyType propertyType, JSONObject biz) {
        OntologyPluginMeta pluginMeta = OntologyPluginMeta.createPluginMeta();
        WorkshopDraftRegistry registry //
                = WorkshopDraftRegistry.findActiveByDomain(pluginMeta.getDomain());
        JSONArray items = new JSONArray();
        String moduleName = null;
        if (registry != null) {
            for (WorkshopDraftItem item : registry.getItems()) {
                items.add(item.toJson());
            }
            moduleName = registry.getModuleName();
        }
        biz.put("draftItems", items);
        // 模块名：前端 Step3 预览组件构造 SSE / 重跑请求的 query 参数（服务器端
        // httpProcess 按它定位注册器）
        biz.put("name", moduleName);
        biz.put(DescriptorsJSON.KEY_IMPL, WorkshopAIGeneratePreviewStep.class.getName());
        biz.put(NAME_ONTOLOGY_DOMAIN, pluginMeta.getDomain());
    }

    @Override
    public ViewContent getViewContentType() {
        return ViewContent.WorkshopDraftPreview;
    }

    /**
     * ⚠️ 框架在装配 tuplelist 视图列元数据时会以本方法产物为<b>探针</b>
     * （{@code MultiItemsViewType.getElementPropertyKeys} → commons-beanutils 枚举
     * 属性描述符），Step3 描述符每次组装都会触发 —— 必须返回可实例化的空壳，
     * 抛异常会让向导首屏/编辑回填整链报错。探针实例用完即弃，不下发前端。
     */
    @Override
    public WorkshopDraftItem createDefault(JSONObject targetCol) {
        return new WorkshopDraftItem(0, WorkshopDraftItem.DraftKind.variable,
                org.apache.commons.lang3.StringUtils.EMPTY,
                org.apache.commons.lang3.StringUtils.EMPTY, List.of(), List.of());
    }

    @Override
    public WorkshopDraftItem create(JSONObject targetCol, BiConsumer<String, String> errorProcess) {
        // POST 侧行重建走 parsePostMCols，本方法与本 tuplelist 类型无关
        //（Infer 的 BaseInferenceParseCreatorFactory 同款抛 NotSupportedException）
        throw new javax.ws.rs.NotSupportedException("workshop draft item can not be created manually");
    }
}
