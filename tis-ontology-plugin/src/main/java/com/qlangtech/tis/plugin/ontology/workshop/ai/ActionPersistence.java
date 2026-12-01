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

import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyAction;
import com.qlangtech.tis.plugin.ontology.OntologyDomain;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionFormDescriptorBuilder;
import com.qlangtech.tis.plugin.ontology.impl.action.ActionParameters;
import com.qlangtech.tis.plugin.ontology.workshop.ai.model.GeneratedAction;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.io.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * step-16.5: Action 三文件落盘链 + 中途失败补偿。
 *
 * <h3>顺序硬约束</h3>
 * <ol>
 *   <li><b>宿主 XML</b>：{@code action-type/<actionName>.xml}（两步骤 Metadata + RuleSetter）——
 *       独立完整，最先落；</li>
 *   <li><b>form 产物</b>：{@code action-type/form/<actionName>.groovy|.json}
 *       （{@link ActionFormDescriptorBuilder#writeToDisk}，执行期 {@code loadFromDisk} 可编译还原）；</li>
 *   <li><b>params XML</b>：{@code action-type/params/<actionName>.xml}——最后落
 *       （先写表单再落参数池：参数名不合法时在持久化之前失败，避免只落下半份配置）。</li>
 * </ol>
 *
 * <p><b>补偿</b>：记录每段已写文件，任一段失败即<b>逆序删除</b>已写文件（幂等，可整体重跑）
 * ——不留半残 Action（三份文件缺任何一份，执行期都会以难以排查的方式失败）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class ActionPersistence {

    private static final Logger logger = LoggerFactory.getLogger(ActionPersistence.class);

    /**
     * 落盘单个 Action 的三份产物。
     *
     * @throws GenerationException 任一段失败（已写文件已回滚，消息自含原始失败原因）
     */
    public static void persist(String domainId, GeneratedAction generated, IPluginContext pluginContext) {
        Objects.requireNonNull(domainId, "domainId can not be null");
        Objects.requireNonNull(generated, "generated can not be null");
        String actionName = generated.actionName();

        OntologyPluginMeta meta = OntologyPluginMeta.create(Ontology.OntologyEnum.Action, domainId)
                .setPluginIdVal(actionName).setPersistence();

        List<File> written = new ArrayList<>();
        try {
            // ① 宿主 XML
            IPluginStore<OntologyAction> hostStore = hostStore(meta);
            hostStore.setPlugins(pluginContext, Optional.empty(),
                    Collections.singletonList(new Descriptor.ParseDescribable<>(generated.host())), false);
            written.add(hostFile(domainId, actionName));

            // ② form 产物（groovy + json；writeToDisk 内部先建目录，失败即抛）
            ActionFormDescriptorBuilder.writeToDisk(meta, generated.params());
            written.add(formFile(domainId, actionName, ".groovy"));
            written.add(formFile(domainId, actionName, ".json"));

            // ③ params XML（最后）
            ActionParameters.getActionParamsStore(meta)
                    .setPlugins(pluginContext, Optional.empty(),
                            Collections.singletonList(new Descriptor.ParseDescribable(generated.params())), false);
            written.add(paramsFile(domainId, actionName));

            logger.info("action {} persisted: host xml + form(groovy/json) + params xml under domain {}",
                    actionName, domainId);
        } catch (Exception e) {
            // 补偿：逆序删除已写文件（幂等，可整体重跑）
            for (int i = written.size() - 1; i >= 0; i--) {
                FileUtils.deleteQuietly(written.get(i));
            }
            throw new GenerationException("Action '" + actionName + "' 落盘失败，已回滚本 Action 已写的 "
                    + written.size() + " 个文件: " + e.getMessage(), e);
        }
    }

    /** 读取已落盘的 Action 宿主（测试/校验用）：必须先 cleanPlugins 清进程内缓存 */
    public static OntologyAction loadHost(String domainId, String actionName) {
        IPluginStore<OntologyAction> store = hostStore(meta(domainId, actionName));
        store.cleanPlugins();
        return store.getPlugin();
    }

    /** 读取已落盘的参数池（宿主级 round-trip 断言用） */
    public static ActionParameters loadParams(String domainId, String actionName) {
        return ActionParameters.loadParameters(meta(domainId, actionName));
    }

    private static OntologyPluginMeta meta(String domainId, String actionName) {
        return OntologyPluginMeta.create(Ontology.OntologyEnum.Action, domainId)
                .setPluginIdVal(actionName).setPersistence();
    }

    /** 与 ActionRuleSetter#processPreSaved 同一处两段式强转（OntologyEnum.getPluginStore 擦除） */
    @SuppressWarnings("unchecked")
    private static IPluginStore<OntologyAction> hostStore(OntologyPluginMeta meta) {
        return (IPluginStore<OntologyAction>) (IPluginStore<?>) Ontology.OntologyEnum.Action
                .getPluginStore(meta);
    }

    private static File hostFile(String domainId, String actionName) {
        return new File(OntologyDomain.getActionDir(domainId),
                Descriptor.getPluginFileName(actionName));
    }

    private static File formFile(String domainId, String actionName, String suffix) {
        File formDir = Ontology.OntologyEnum.Action.storeKeyGetter
                .getAssistRootDir(domainId, Optional.of(ActionFormDescriptorBuilder.KEY_FORM_SUB_DIR));
        return new File(formDir, actionName + suffix);
    }

    private static File paramsFile(String domainId, String actionName) {
        // 子目录名与 ActionParameters.getActionParamsStore 的 subModule 一致（常量非 public，
        // 这里按其字面值 "params" 落点——loadParameters 的 javadoc 亦钉死了这一目录形态）
        File paramsDir = new File(OntologyDomain.getActionDir(domainId), "params");
        return new File(paramsDir, Descriptor.getPluginFileName(actionName));
    }
}
