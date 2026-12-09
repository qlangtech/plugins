package com.qlangtech.tis.plugin.ontology.workshop.ai.model;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.plugin.ds.IMultiElement;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Workshop AI 生成向导（step-22）：Step3 预览步骤的逐实例草稿条目。
 *
 * <p>照 Infer 流程 {@code InferenceParse} 的形状：实现 {@link IMultiElement} 承载在
 * Step3 的 {@code MULTI_SELECTABLE} tuplelist 字段里；{@code selected} 由前端勾选
 * 否决改写、随最终提交回传（POST 侧经 {@code WorkshopDraftItemCreatorFactory#parsePostMCols}
 * 重建），宿主 {@code afterManipuldateProcess} 据此算 skipIds 只落盘选中项。
 *
 * <p>依赖完整性载荷：{@code varRefs}/{@code actionRefs} 是本条目引用的<b>批内</b>
 * 变量 / Action identity（widget → 变量经 {@code ConfigValidator#extractBindings}，
 * widget → Action 经 {@code DraftRefsExtractor}），供 {@code DraftDependencyValidator}
 * 校验「否决被引用项必须级联否决引用方」。
 *
 * <p>线格式键名与 {@link #toJson()} 一致；SSE 逐实例事件与字段 enum 载荷
 * （{@code appendExternalJsonProp}）都走它。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class WorkshopDraftItem implements IMultiElement {

    public static final String KEY_ID = "id";
    public static final String KEY_KIND = "kind";
    public static final String KEY_NAME = "name";
    public static final String KEY_SUMMARY = "summary";
    public static final String KEY_SELECTED = "selected";
    public static final String KEY_VAR_REFS = "varRefs";
    public static final String KEY_ACTION_REFS = "actionRefs";

    /**
     * 草稿条目类别（固定取值集合 → ENUM 口径；label 供前端分组展示）。
     */
    public enum DraftKind {
        variable("变量"), action("Action"), widget("Widget");

        public final String label;

        DraftKind(String label) {
            this.label = label;
        }

        public static DraftKind parse(String token) {
            for (DraftKind k : values()) {
                if (k.name().equals(token)) {
                    return k;
                }
            }
            throw new IllegalStateException("illegal draft kind token:" + token);
        }
    }

    private final int id;
    private final DraftKind kind;
    private final String name;
    private final String summary;
    private final List<String> varRefs;
    private final List<String> actionRefs;
    private boolean selected = true;

    public WorkshopDraftItem(int id, DraftKind kind, String name, String summary,
                             List<String> varRefs, List<String> actionRefs) {
        this.id = id;
        this.kind = Objects.requireNonNull(kind, "kind can not be null");
        this.name = StringUtils.trimToEmpty(name);
        this.summary = StringUtils.trimToEmpty(summary);
        this.varRefs = (varRefs == null) ? List.of() : List.copyOf(varRefs);
        this.actionRefs = (actionRefs == null) ? List.of() : List.copyOf(actionRefs);
    }

    public int getId() {
        return this.id;
    }

    public DraftKind getKind() {
        return this.kind;
    }

    @Override
    public String getName() {
        return this.name;
    }

    public String getSummary() {
        return this.summary;
    }

    public List<String> getVarRefs() {
        return this.varRefs;
    }

    public List<String> getActionRefs() {
        return this.actionRefs;
    }

    public boolean isSelected() {
        return this.selected;
    }

    public void setSelected(boolean selected) {
        this.selected = selected;
    }

    /**
     * IdList 兜底存 val 契约：勾选态以 id 字符串为 val 记账（内存 InferenceParse 同款）。
     */
    public String identityValue() {
        return String.valueOf(this.id);
    }

    public JSONObject toJson() {
        JSONObject j = new JSONObject();
        j.put(KEY_ID, this.id);
        j.put(KEY_KIND, this.kind.name());
        j.put(KEY_NAME, this.name);
        j.put(KEY_SUMMARY, this.summary);
        j.put(KEY_SELECTED, this.selected);
        j.put(KEY_VAR_REFS, new JSONArray(this.varRefs));
        j.put(KEY_ACTION_REFS, new JSONArray(this.actionRefs));
        return j;
    }

    public static WorkshopDraftItem parse(JSONObject j) {
        DraftKind kind = DraftKind.parse(j.getString(KEY_KIND));
        List<String> varRefs = parseRefs(j.getJSONArray(KEY_VAR_REFS));
        List<String> actionRefs = parseRefs(j.getJSONArray(KEY_ACTION_REFS));
        WorkshopDraftItem item = new WorkshopDraftItem( //
                Objects.requireNonNull(j.getInteger(KEY_ID), "id can not be null") //
                , kind, j.getString(KEY_NAME), j.getString(KEY_SUMMARY), varRefs, actionRefs);
        // POST JSON 中没有该字段，视为"默认选中"，返回 true（InferenceParse 同款口径）
        Boolean selected = j.getBoolean(KEY_SELECTED);
        item.setSelected(selected == null || selected);
        return item;
    }

    private static List<String> parseRefs(JSONArray arr) {
        if (arr == null) {
            return List.of();
        }
        List<String> result = new ArrayList<>(arr.size());
        for (Object o : arr) {
            result.add(String.valueOf(o));
        }
        return result;
    }

    @Override
    public String toString() {
        return "WorkshopDraftItem{id=" + id + ", kind=" + kind + ", name='" + name
                + "', selected=" + selected + "}";
    }
}
