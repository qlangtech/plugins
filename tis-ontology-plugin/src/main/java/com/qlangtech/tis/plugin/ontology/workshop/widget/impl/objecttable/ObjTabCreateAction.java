package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.objecttable;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

/**
 * Object Table 行级 CUD 动作 —— <b>create</b> 行元素（标题栏「新建」按钮）。
 *
 * <p>为什么独立成类而不与 update / delete 共用一套字段：create 动作的入参不是选中对象
 * （新建没有 objectRids 可言），也不依赖行选中，二次确认又与「弹新建表单」这一步重复 ——
 * 共用类的这三个字段在 create 行上全是噪音，且框架没有按字段值隐藏字段的条件可见性机制，
 * 只能按角色拆实现类（见基类 {@link ObjTabRowAction} 的类注释）。
 * 行表单因此只有「行角色 + 本体动作」两个字段。
 *
 * <h3>identity = role 单常量枚举</h3>
 * {@code Role} 只含 {@code create} 一个常量：行编辑表单里的 role 下拉没有别的选项，
 * 「impl 与 role 不一致」的行在源头不可构造；{@code identityValue()} 回常量名
 * {@code "create"}，与勾选器 {@code Option.value}、前端 {@code role} 字面量逐字一致。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2027/1/1
 */
public class ObjTabCreateAction extends ObjTabRowAction {

    /**
     * 行角色（本类恒为 create），兼作 type-13 行 identity。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.ENUM, validate = {Validator.require})
    public Role role = Role.create;

    /**
     * 单常量枚举：常量名即行 identity 与前端 role 字面量；中文说明走 shortComment。
     */
    public enum Role implements DescriptorUseableShortComment {
        create("新建动作");
        public final String label;

        Role(String label) {
            this.label = label;
        }

        @Override
        public String shortComment() {
            return this.label;
        }
    }

    public ObjTabCreateAction() {
    }

    public ObjTabCreateAction(Role role) {
        this.role = role;
    }

    @Override
    public String identityValue() {
        return this.role == null ? null : this.role.name();
    }

    /**
     * 要执行的本体动作（当前本体域中已定义的 Action 名）。create 动作通常走「弹出新建表单」路径。
     */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String actionId;

    @TISExtension
    public static class DftDescriptor extends ObjTabRowAction.BasicDescriptor {

        @Override
        public String shortComment() {
            return "新建动作";
        }

        @Override
        public String getDisplayName() {
            return "CreateAction";
        }
    }
}
