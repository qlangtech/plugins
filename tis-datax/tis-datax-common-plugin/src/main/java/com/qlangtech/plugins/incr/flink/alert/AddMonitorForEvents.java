package com.qlangtech.plugins.incr.flink.alert;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Sets;
import com.qlangtech.tis.config.ParamsConfig;
import com.qlangtech.tis.datax.DataXName;
import com.qlangtech.tis.datax.DefaultDataXProcessorManipulate;
import com.qlangtech.tis.datax.IManipulateStatus;
import com.qlangtech.tis.datax.TimeFormat;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.IdentityDesc;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.alert.AlertChannel;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ds.manipulate.ManipulateItemsProcessor;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;
import com.qlangtech.tis.util.HeteroEnum;
import com.qlangtech.tis.util.IPluginContext;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * 为当前用户添加报警
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2025/11/17
 */
public class AddMonitorForEvents extends DefaultDataXProcessorManipulate
        implements IdentityName, DefaultDataXProcessorManipulate.MonitorForEventsManager, IManipulateStatus, IdentityDesc<JSONObject> {

    private static final String KEY_ALERT_CHANNEL = "alertChannel";
    /**
     * 是否启效
     */
    @FormField(ordinal = 2, type = FormFieldType.ENUM, validate = {Validator.require})
    public Boolean turnOn;

    private transient int alertSendCount;
    private transient long lastSendTimestamp = -1;

    /**
     * 选择发送渠道
     */
    @FormField(ordinal = 3, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public List<String> alertChannel;

    @Override
    public boolean isActivate() {
        return this.turnOn;
    }

    @Override
    public JSONObject describePlugin() {
        return Descriptor.getManipulateMeta(false, this);
    }

    /**
     * 在前端tag中可以显示执行状态
     *
     * @return
     */
    @Override
    public ManipulateStateSummary manipulateStatusSummary() {
        final StringBuilder summary = new StringBuilder("当前处于‘" + (turnOn ? "激活" : "禁用") + "’状态");
        if (turnOn) {
            summary.append("，已经向消息通道发送").append(this.alertSendCount).append("条报警消息");
            if (this.lastSendTimestamp > 0) {
                summary.append("，最近发送时间：").append(TimeFormat.yyyyMMdd_HH_mm_ss.format(this.lastSendTimestamp));
            }
        }
        return new ManipulateStateSummary(
                Collections.singletonList(IManipulateStatus.create(String.valueOf(this.alertSendCount)))
                , summary.toString(), turnOn);
    }

    @Override
    public void addSendCount() {
        alertSendCount++;
        this.lastSendTimestamp = TimeFormat.getCurrentTimeStamp();
    }

    @Override
    public List<AlertChannel> getAlertChannels() {
        return AlertChannel.load(Sets.newHashSet(alertChannel));
    }

    /**
     * creator：paramCfg 路由跳 params-cfg 创建/管理页（范本 {@code LLMProvider.getExistProviders}；
     * targetItemDesc 即 ParamsConfig 分类名，hetero 取全局存储 HeteroEnum.PARAMS_CONFIG）。
     *
     * <p>候选 displayName 不能取自 {@code TIS.get().getDescriptorList(ParamsConfig.class)} 动态枚举：
     * 该方式默认渠道实现插件已安装，而候选构建期插件很可能尚未安装，动态枚举会得到空集（静默丢失全部入口）。
     * 故用固定约定 {@code EndType + AlertChannel.KEY_DP_CHAN} 静态拼装；descriptor 本身在用户
     * 点击入口时才经 {@code get_descriptor} 惰性解析，插件未装时前端会引导安装。</p>
     */
    private static PluginExtraProps.FieldRefCreator createChannelCreator() {
        PluginExtraProps.FieldRefCreator creator = new PluginExtraProps.FieldRefCreator();
        creator.setLabel("配置");
        creator.setAssistType(PluginExtraProps.RouterAssistType.paramCfg);
        List<IEndTypeGetter.EndType> channelEndTypes = List.of( //
                IEndTypeGetter.EndType.WeCom, IEndTypeGetter.EndType.DingTalk, IEndTypeGetter.EndType.Lark //
                , IEndTypeGetter.EndType.Email, IEndTypeGetter.EndType.Http);
        for (IEndTypeGetter.EndType endType : channelEndTypes) {
            creator.addCandidatePlugin(new PluginExtraProps.CandidatePlugin( //
                    String.valueOf(endType) + AlertChannel.KEY_DP_CHAN   // 如 WeCom_Chan
                    , Optional.of(AlertChannel.KEY_CATEGORY)             // targetItemDesc=ParamsConfig 分类名
                    , HeteroEnum.PARAMS_CONFIG.identity));
        }
        return creator;
    }

//    @Override
//    protected void (IPluginContext pluginContext, Optional<Context> context, ManipulateItemsProcessor itemsProcessor) {
//
//    }

    @Override
    protected void process(IPluginContext pluginContext, Context context, DataXName pipelineName, ManipulateItemsProcessor itemsProcessor) {

    }


//    @Override
//    public String identityValue() {
//        return this.name;
//    }

    @TISExtension
    public static class DefaultDesc extends DefaultDataXProcessorManipulate.BasicDesc implements IEndTypeGetter {
        public DefaultDesc() {
            super();
            // creator 与候选项均收口在代码侧注册，json 资源里的 creator 段随之省略。
            // 排除免模板变体渠道（*_Chan_WithoutTpl）：其专供 ImNotifyChannel 内置场景选用，
            // 不进入增量同步监控的通用告警渠道候选，见 AlertChannel.isWithoutTplVariant()
            this.registerSelectOptions(KEY_ALERT_CHANNEL, PluginExtraProps.FieldRefConfig.lazy( //
                    AddMonitorForEvents::createChannelCreator, //
                    () -> ParamsConfig.getItems(AlertChannel.KEY_CATEGORY, Optional.empty(), //
                            (AlertChannel p) -> !p.isWithoutTplVariant())));
        }

        public boolean validateName(
                IFieldErrorHandler msgHandler, Context context, String fieldName, String value) {
            if (!MonitorForEventsManager.KEY_ALERT.equals(value)) {
                msgHandler.addFieldError(context, fieldName, "名称必须为：" + MonitorForEventsManager.KEY_ALERT);
                return false;
            }
            return true;
        }

        @Override
        public EndType getEndType() {
            return EndType.Alert;
        }

        @Override
        public boolean isManipulateStorable() {
            return true;
        }

        @Override
        public String getDisplayName() {
            return "Add Monitor for Alert";
        }

        @Override
        public String shortComment() {
            return "实时增量同步报警功能";
        }
    }
}
