package com.qlangtech.tis.plugin.ontology.workshop.widget.impl.objecttable;

import com.qlangtech.tis.extension.DescriptorUseableShortComment;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;

/**
 * Object Table 行级 CUD 动作 —— <b>update / delete</b> 行元素（选中行操作列下拉菜单项）。
 *
 * <p>update 与 delete 的字段集合完全一致（都要绑「入参对象来源」、都可能要二次确认），
 * 合用一个实现类；两者以 {@code role} 取值区分放置位置。与 create 行
 * （{@link ObjTabCreateAction}）分家的原因见基类注释 —— 框架没有条件可见性机制，
 * create 用不到的字段只能不在这条继承链上。
 *
 * <h3>刻意不设 requiresSelection 字段</h3>
 * 「未选中对象时置灰」是 button-group 的语义（按钮常驻可见，才需要按选中态启停）；
 * 而本表格的行下拉<b>本来就只在选中行上渲染</b>（{@code activeObjectVar} 锚定），
 * 选中是渲染前提，create 又不依赖行选中 —— 该字段对三个角色都无意义，从
 * {@code OntologyActionClickAction} 逐字照搬字段时曾把它一并带入，本次删净。
 *
 * <h3>identity = role 枚举</h3>
 * {@code Role} 只含 update / delete 两个常量（create 属于 {@link ObjTabCreateAction}），
 * 行主键查重保证每角色至多一行；{@code identityValue()} 回常量名，与勾选器
 * {@code Option.value}、前端 {@code role} 字面量逐字一致。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2027/1/1
 */
public class ObjTabUpdateDeleteAction extends ObjTabRowAction {

    /**
     * 行角色（update / delete 二选一），兼作 type-13 行 identity：
     * update / delete 的动作以菜单项出现在选中行末列的操作下拉里。
     */
    @FormField(identity = true, ordinal = 0, type = FormFieldType.ENUM, validate = {Validator.require})
    public Role role;

    /**
     * 角色枚举：常量名即行 identity 与前端 role 字面量；中文说明走 shortComment。
     */
    public enum Role implements DescriptorUseableShortComment {
        update("更新动作"), delete("删除动作");
        public final String label;

        Role(String label) {
            this.label = label;
        }

        @Override
        public String shortComment() {
            return this.label;
        }
    }

    public ObjTabUpdateDeleteAction() {
    }

    public ObjTabUpdateDeleteAction(Role role) {
        this.role = role;
    }

    @Override
    public String identityValue() {
        return this.role == null ? null : this.role.name();
    }

    /**
     * 要执行的本体动作（当前本体域中已定义的 Action 名）
     */
    @FormField(ordinal = 1, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String actionId;

    /**
     * 作为动作入参的对象来源 —— 该变量中的对象 rid 列表会被送进动作的 objectRids。
     * 按约定须与 Widget 的 {@code activeObjectVar} 绑定同一变量：行点击会把选中行写入该变量，
     * 执行时以变量当前值作为动作入参。
     */
    @FormField(ordinal = 2, type = FormFieldType.SELECTABLE, validate = {Validator.require})
    public String selectedObjectsVar;

    /**
     * 执行前是否二次确认
     */
    @FormField(ordinal = 3, type = FormFieldType.ENUM, validate = {Validator.require})
    public Boolean confirmBeforeExecute = false;

    @TISExtension
    public static class DftDescriptor extends ObjTabRowAction.BasicDescriptor {

        @Override
        public String shortComment() {
            return "更新删除动作";
        }

        @Override
        public String getDisplayName() {
            return "UpdateDeleteAction";
        }
    }
}
