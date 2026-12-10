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

package com.qlangtech.tis.plugin.ontology.impl.action.rule;

import com.qlangtech.tis.config.ParamsConfig;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.alert.AlertChannel;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.util.HeteroEnum;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * 即时消息通知渠道（如钉钉、企业微信）。
 *
 * <p>通知目标为已配置的告警渠道（{@link AlertChannel} 实例，多选），候选仅列出即时消息类渠道的
 * <b>免模板变体</b>（displayName 以 {@link AlertChannel#KEY_DP_CHAN_WITHOUT_TPL} 结尾，即
 * DingTalk/WeCom/Lark_Chan_WithoutTpl），发送时按渠道自身配置投递，
 * 本类不再感知 IM 平台差异与消息模板内容。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/23
 */
public class ImNotifyChannel extends NotifyChannel {

    public static final String KEY_CHANNEL = "channel";

    /** 仅即时消息类渠道进入候选 */
    private static final Set<IEndTypeGetter.EndType> IM_CHANNEL_ENDTYPES = Set.of( //
            IEndTypeGetter.EndType.DingTalk, IEndTypeGetter.EndType.WeCom, IEndTypeGetter.EndType.Lark);

    /**
     * 通知目标：已配置的告警渠道（AlertChannel 实例名，多选——json 侧 {@code enumMode=multiple}）
     */
    @FormField(ordinal = 0, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public List<String> channel;

    @Override
    public List<UDFDesc> getLiteria() {
        return List.of(new UDFDesc(KEY_CHANNEL, this.channel == null ? null : String.join(",", this.channel)));
    }

    /**
     * 为后续 NotificationRule 真实发送预留：加载已选的全部 AlertChannel 实例
     */
    public List<AlertChannel> loadChannels() {
        if (this.channel == null || this.channel.isEmpty()) {
            throw new IllegalStateException("channel can not be empty");
        }
        return AlertChannel.load(new HashSet<>(this.channel));
    }

    /**
     * creator：paramCfg 路由跳 params-cfg 创建/管理页，candidatePlugins=IM 类渠道的免模板变体入口
     * （范本 LLMProvider.getExistProviders；targetItemDesc 即 ParamsConfig 分类名，
     * hetero 取全局存储 HeteroEnum.PARAMS_CONFIG）
     *
     * <p>候选 displayName 不能取自 {@code TIS.get().getDescriptorList(ParamsConfig.class)} 动态枚举：
     * 该方式默认告警渠道插件（tis-alert-channel-plugin）已安装，而本 creator 在候选构建期执行时
     * 插件很可能尚未安装，动态枚举会得到空集（静默丢失全部入口）。故用固定约定
     * {@code EndType + AlertChannel.KEY_DP_CHAN_WITHOUT_TPL} 静态拼装；descriptor 本身在用户
     * 点击入口时才经 {@code get_descriptor} 惰性解析，插件未装时前端会引导安装。</p>
     */
    private static PluginExtraProps.FieldRefCreator createChannelCreator() {
        PluginExtraProps.FieldRefCreator creator = new PluginExtraProps.FieldRefCreator();
        creator.setLabel("配置");
        creator.setAssistType(PluginExtraProps.RouterAssistType.paramCfg);
        List<IEndTypeGetter.EndType> imChannelEndTypes = List.of( //
                IEndTypeGetter.EndType.DingTalk, IEndTypeGetter.EndType.WeCom, IEndTypeGetter.EndType.Lark);
        for (IEndTypeGetter.EndType endType : imChannelEndTypes) {
            creator.addCandidatePlugin(new PluginExtraProps.CandidatePlugin( //
                    String.valueOf(endType) + AlertChannel.KEY_DP_CHAN_WITHOUT_TPL  // 如 WeCom_Chan_WithoutTpl
                    , Optional.of(AlertChannel.KEY_CATEGORY)          // targetItemDesc=ParamsConfig 分类名
                    , HeteroEnum.PARAMS_CONFIG.identity));
        }
        return creator;
    }

    @TISExtension
    public static class DftDescriptor extends BaseDescriptor implements DescriptorUseableShortComment {

        public DftDescriptor() {
            // 候选/creator 均惰性求值，descriptor 扫描期不触发 params store 加载
            // 候选实例双重收敛：IM 类渠道（EndType ∈ DingTalk/WeCom/Lark）且为免模板变体
            // （displayName 以 KEY_DP_CHAN_WITHOUT_TPL 结尾），与 creator 入口同口径
            this.registerSelectOptions(KEY_CHANNEL, PluginExtraProps.FieldRefConfig.lazy(
                    ImNotifyChannel::createChannelCreator,
                    () -> ParamsConfig.getItems(AlertChannel.KEY_CATEGORY, Optional.empty(),
                            (AlertChannel p) -> IM_CHANNEL_ENDTYPES.contains(p.getEndType()) //
                                    && p.isWithoutTplVariant())));
        }

        @Override
        public String getDisplayName() {
            return "即时消息";
        }

        @Override
        public String shortComment() {
            return "IM 即时消息（如钉钉、企业微信），复用已配置的告警渠道";
        }
    }
}
