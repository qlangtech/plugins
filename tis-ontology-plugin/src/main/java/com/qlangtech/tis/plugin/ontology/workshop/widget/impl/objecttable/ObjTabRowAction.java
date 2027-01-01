package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.objecttable;

import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Object Table 行级 CUD 动作的 type-13（{@code MULTI_DESCRIBLE_PLUGIN}）多态基类：
 * {@link com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ObjectTableWidget#itemManipulates}
 * 的一行 = 一个「角色 + 本体动作」，角色由<b>实现类</b>承载，基类只承担公共骨架。
 *
 * <h3>为什么是多态，而不是「一个 role 枚举 + 若干可空载荷字段」</h3>
 * create 行只需要「本体动作」一个业务字段，update / delete 行还需要「入参对象来源 / 二次确认」；
 * 框架<b>没有任何按字段值隐藏字段的条件可见性机制</b>（只有静态的 {@code advance} 分组），扁平化
 * 后 create 行的表单会渲染出一堆与它无关的字段（曾实测过的形态）。与
 * {@code EventConfig} 的取舍完全同构：载荷字段随角色两两不同 → 每个角色一个实现类。
 *
 * <h3>⚠️ 本基类是抽象类 —— 存量测试配置需清空重配</h3>
 * 拆分前的 {@code ObjTabRowAction} 是「role 单枚举 + 全字段」的具体类；模块 XML 里已落盘的行元素
 * {@code impl} 指向该类名，本类改抽象后 XStream 无法实例化（模块加载会失败）。该功能落地当日即重构，
 * 无存量生产数据，重新在配置面板勾选一遍即可。
 *
 * <h3>identity 契约</h3>
 * type-13 行必须恰有一个 {@code identity = true} 字段（缺了 {@code DescriptorsJSON} 直接抛
 * {@code property identityProp can not be null}）。identity 字段由<b>各实现类自行声明</b>
 * （{@code role} 枚举、常量集收窄到本实现承载的角色）：实现类各自的枚举只含自己的常量，
 * 行编辑表单里 role 下拉没有「改成别的角色」的选项，从根上杜绝「impl 与 role 不一致」的行。
 * 行主键查重据此天然保证「每个角色至多一行」。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2027/1/1
 */
public abstract class ObjTabRowAction implements Describable<ObjTabRowAction>, IPluginStore.MultiDescribleElement {

    /**
     * 各实现类 descriptor 的共同基类 —— 泛型参数固定为多态基类 {@link ObjTabRowAction}。
     *
     * <p>候选池 / 列表展现配置全部放在这一层而不是各实现 descriptor：勾选器流程 POST 的
     * {@code impl} 参数取「表中第一行的 impl 描述符（空表则描述符表第一个）」
     * （前端 {@code MultiChildViewDescriptor#resolve}），落在哪个实现上<b>不可预期</b>；
     * 放基类则无论 POST 到谁，经继承都命中同一份实现。两个实现 descriptor 只需各自覆写
     * {@code shortComment()} / {@code getDisplayName()}。
     */
    public abstract static class BasicDescriptor extends MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<ObjTabRowAction> {

        public BasicDescriptor() {
            super();
            // 与 OntologyActionClickAction.DefaultDescriptor 同源的两条候选注册：
            // SELECTABLE 字段漏注册的表现是 DescriptorsJSON#getSelectOptions 直接抛
            // 「has not been register」，整张配置表单打不开。
            // selectedObjectsVar 只存在于 ObjTabUpdateDeleteAction 上，create 描述符多注册的这条
            // 永远不会被查询（该实现没有这个属性），放这里免去两个子类各写一遍。
            this.registerSelectOptions("actionId", WidgetOptionHelper.getOntologyActionEntryOptions());
            this.registerSelectOptions("selectedObjectsVar", WidgetOptionHelper.getObjectSetVariableOptions());
        }

        /**
         * 三个固定角色构成可枚举候选池（{@code enumableSet = true}）：点 [+添加] 打开勾选器，
         * 勾选即建行 —— role 的合法性在源头收口，不再产生角色拼错 / 留空的行；
         * 「每角色至多一行」的查重仍由 identity（= role）行主键兜底。
         */
        @Override
        public EnumableSetCfg getEnumableSetCfg() {
            return new EnumableSetCfg(true);
        }

        /**
         * 勾选器候选 = 三个固定角色，其中 create 候选给 {@link ObjTabCreateAction} 实例、
         * update / delete 候选给 {@link ObjTabUpdateDeleteAction} 实例（角色即实现）。
         *
         * <h3>必须复用宿主已配置的同角色行</h3>
         * {@code generate_target_instance} 会按勾选结果以候选实例<b>整体重建</b>列表字段
         * （{@code MultiDescribleElementSetSelector} 的该分支按 identityValue 过滤候选后直接回传），
         * 若每个角色的候选元素都是全新实例，重开勾选器再确认一次就会把该行已绑定的
         * actionId / selectedObjectsVar 静默清掉。因此这里先读宿主当前的 {@code itemManipulates}
         * （generate 阶段相关字段白名单已含目标字段本身；get_desc 阶段可能未带上 → 容忍 null），
         * 有同角色行就原样复用，同时把它标记为已勾选。
         *
         * <p>⚠️ {@code Option.value} 必须与 {@code identityValue()}（= role 常量名）逐字一致 ——
         * 它是勾选过滤的唯一凭据，不一致的表现是「勾了却加不进、静默无反应」。
         */
        @Override
        protected List<Pair<Option, IPluginStore.MultiDescribleElement>> getEnumableCandidateSet(ParseDescribable<?> describable) {
            Map<String, ObjTabRowAction> configured = new HashMap<>();
            Object hostInstance = describable.getInstance();
            if (hostInstance instanceof ObjectTableWidget widget && widget.itemManipulates != null) {
                for (ObjTabRowAction row : widget.itemManipulates) {
                    if (row != null && row.identityValue() != null) {
                        configured.put(row.identityValue(), row);
                    }
                }
            }

            List<Pair<Option, IPluginStore.MultiDescribleElement>> candidates = Lists.newArrayList();
            candidates.add(candidate(ObjTabCreateAction.Role.create, configured));
            candidates.add(candidate(ObjTabUpdateDeleteAction.Role.update, configured));
            candidates.add(candidate(ObjTabUpdateDeleteAction.Role.delete, configured));
            return candidates;
        }

        private Pair<Option, IPluginStore.MultiDescribleElement> candidate(
                Enum<?> role, Map<String, ObjTabRowAction> configured) {
            // 角色枚举常量名即行 identity（create / update / delete），各实现类约定一致；
            // 勾选项显示名取枚举的中文 shortComment（DescriptorUseableShortComment 约定）
            String roleName = role.name();
            String label = role instanceof DescriptorUseableShortComment comment ? comment.shortComment() : roleName;
            ObjTabRowAction existing = configured.get(roleName);
            ObjTabRowAction row = (existing != null) ? existing : newRoleRow(roleName);
            Option opt = new Option(label, roleName) {
                @Override
                public String description() {
                    return switch (roleName) {
                        case "create" -> "入口：表格标题栏「新建」按钮";
                        case "update", "delete" -> "入口：选中行操作列下拉菜单";
                        default -> null;
                    };
                }
            }.setChecked(existing != null);
            return Pair.of(opt, row);
        }

        private ObjTabRowAction newRoleRow(String roleName) {
            return switch (roleName) {
                case "create" -> new ObjTabCreateAction(ObjTabCreateAction.Role.create);
                case "update" -> new ObjTabUpdateDeleteAction(ObjTabUpdateDeleteAction.Role.update);
                case "delete" -> new ObjTabUpdateDeleteAction(ObjTabUpdateDeleteAction.Role.delete);
                default -> throw new IllegalStateException("illegal role name:" + roleName);
            };
        }

        /**
         * 表格视图（≤3 行的紧凑列表）：role 列可点击进入行编辑，actionId 列给出动作名摘要。
         * 两个实现类的行共用同一份列配置（列字段 role / actionId 各实现类都有）。
         */
        @Override
        public ViewStyle viewStyle() {
            return ViewStyle.Table;
        }

        @Override
        public List<ColConfig> colsConfig() {
            return Lists.newArrayList( //
                    new ColConfig("role").setClickable(), //
                    new ColConfig("actionId"));
        }
    }
}
