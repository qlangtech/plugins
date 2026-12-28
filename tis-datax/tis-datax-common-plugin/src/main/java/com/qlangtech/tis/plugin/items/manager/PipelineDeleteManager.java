package com.qlangtech.tis.plugin.items.manager;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.dao.ICommonDAOContext;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.lang.TisException;
import com.qlangtech.tis.manage.IAppSource;
import com.qlangtech.tis.manage.biz.dal.dao.IApplicationDAO;
import com.qlangtech.tis.manage.biz.dal.pojo.AppType;
import com.qlangtech.tis.manage.biz.dal.pojo.Application;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.incr.IncrStreamFactory;
import com.qlangtech.tis.util.IPluginContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 对前端管道列表页面（applist）中被勾选的数据管道记录执行批量删除
 * <p>
 * 删除语义与单条删除保持一致，资源删除事务单元收敛在
 * {@link IAppSource#deletePipelineResources}（目录移垃圾箱、构建历史与管道记录删除、缓存清理）
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/26
 * @see ApplicationListItemsDeleteManager 相同类型的操作插件
 * // @see com.qlangtech.tis.coredefine.module.action.DataxAction#doDeleteDatax 单条删除逻辑
 */
public class PipelineDeleteManager extends ListItemsManager implements IPluginStore.ManipuldateProcessor {

    private static final Logger logger = LoggerFactory.getLogger(PipelineDeleteManager.class);

    @Override
    public void execute(IPluginContext pluginContext, Context context) {
        List<String> pipelineNames = this.targetIds.stream()
                .map(IdentityName::identityValue).toList();
        if (pipelineNames.isEmpty()) {
            throw new IllegalStateException(" ids can not be empty ");
        }
        ICommonDAOContext daoContext = ((ICommonDAOContext) pluginContext);
        IApplicationDAO applicationDAO = daoContext.getApplicationDAO();

        // 预校验：所有勾选管道必须在任何破坏性操作之前全部通过
        List<Integer> appIds = new ArrayList<>(pipelineNames.size());
        for (String pipelineName : pipelineNames) {
            Application app = applicationDAO.selectByName(pipelineName);
            if (app == null) {
                throw TisException.create("管道'" + pipelineName + "'不存在，无法执行删除");
            }
            if (app.getAppType() == null || app.getAppType() != AppType.DataXPipe.getType()) {
                throw TisException.create("记录'" + pipelineName + "'不是数据管道类型（appType:"
                        + app.getAppType() + "），无法执行删除");
            }
            IncrStreamFactory.assertNoActiveInstance(pipelineName);
            appIds.add(app.getAppId());
        }

        // 逐管道执行删除，每条管道独立 try/catch，失败时还原该管道配置目录并中断
        List<String> deletedPipelines = new ArrayList<>();
        for (int i = 0; i < pipelineNames.size(); i++) {
            String pipelineName = pipelineNames.get(i);
            Integer appId = appIds.get(i);
            this.deletePipeline(pluginContext, daoContext, pipelineName, appId, deletedPipelines);
            deletedPipelines.add(pipelineName);
        }

        // 保存已经删除的ids
        sendDeleteIds2Client(pluginContext, context, pipelineNames);
        addLoggerMsg(deletedPipelines.size(), deletedPipelines.stream());
    }

    /**
     * 参考：CoreAction.doDeleteDatax
     */
    private void deletePipeline(IPluginContext pluginContext, ICommonDAOContext daoContext,
                                String pipelineName, Integer appId, List<String> deletedPipelines) {
        try {
            // 管道资源删除事务单元在 core 层：IAppSource.deletePipelineResources
            IAppSource.deletePipelineResources(pluginContext, daoContext, pipelineName, appId);
        } catch (IOException | RuntimeException e) {
            throw TisException.create("删除管道'" + pipelineName + "'失败：" + e.getMessage()
                    + (deletedPipelines.isEmpty() ? ""
                    : "，管道" + deletedPipelines.stream().map((n) -> "'" + n + "'").collect(Collectors.joining(","))
                    + "已成功删除"), e);
        }
    }

    private void addLoggerMsg(int count, Stream<String> names) {
        logger.info("delete type of {} records {} rows {}", this.parseTargetResType(), count,
                names.collect(Collectors.joining(",")));
    }

    @TISExtension
    public static class DefaultDesc extends ListItemsManager.BasicDesc {
        public DefaultDesc() {
            super();
        }

        @Override
        public ListItemsManagerTargetResType parseTargetResType() {
            return ListItemsManagerTargetResType.PipelineRecord;
        }

        @Override
        public ListItemsManagerAction getAction() {
            return ListItemsManagerAction.DELETION_ACTION;
        }
    }
}
