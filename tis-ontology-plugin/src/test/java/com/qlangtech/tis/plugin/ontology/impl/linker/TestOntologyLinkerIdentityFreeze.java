package com.qlangtech.tis.plugin.ontology.impl.linker;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.plugin.IdentityName;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyLinker;
import com.qlangtech.tis.util.UploadPluginMeta;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Optional;

/**
 * 针对「控制台置换 Link Type 的 left/right 后，按名加载全部断链」的线上 case。
 *
 * <p>根因：派生名 {@code left_join_right}（{@link LinkResources#getLinkIdentityName()}）随
 * left/right 编辑而漂移，而落盘文件名是创建时固化的 store key——置换后 identity 隐式改名，
 * {@code OntologyLinker.load} 按新名字找文件找不到，{@code BaiscAssistStoreGetter.load} 的
 * {@code requireNonNull(getPlugin())} 抛 NPE。
 *
 * <p>修复（identity 创建期固化）：identity 落盘字段 {@code identityName} 首次保存时写入
 * 本次 store key，此后不再变化；派生名只作为存量实例（字段为空）的回退。本测试各钉一层：
 * <ol>
 *   <li>存量实例回退派生名，行为与历史版本一致；</li>
 *   <li>已固化实例：left/right 再怎么置换 identity 都不漂移；</li>
 *   <li>修改保存路径（{@code beforeSaved} 钩子）：identity 固化取「本次保存的 store key」
 *       而非派生名——这是防复发的关键，即使本次保存改变了 left/right 也不会把 identity
 *       固化成漂移后的新名；</li>
 *   <li>取不到请求 meta 时（如单测直调）不固化，保持回退语义。</li>
 * </ol>
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/8
 */
public class TestOntologyLinkerIdentityFreeze {

    /**
     * 存量实例（identityName 为空）：identityValue 回退派生名 left_join_right，与历史版本一致。
     */
    @Test
    public void legacyInstanceFallsBackToDerivedName() {
        DefaultOntologyLinker linker = buildLinker("payinfo", "paydetail");
        Assert.assertEquals("payinfo_join_paydetail", linker.identityValue());
        Assert.assertNull("存量实例在首次落盘前必须保持未固化状态", getFrozenName(linker));
    }

    /**
     * 已固化实例：left/right 再怎么置换 identity 都不漂移（本次线上 case 的回归钉）。
     */
    @Test
    public void frozenIdentitySurvivesEndSwap() {
        DefaultOntologyLinker linker = buildLinker("paydetail", "payinfo");
        setFrozenName(linker, "paydetail_join_payinfo");

        // 模拟用户在控制台置换 left/right
        RelationshipTypeObjectTypeForeignKeys fks =
                (RelationshipTypeObjectTypeForeignKeys) linker.getMultiStepsSavedItems()[1];
        String tmp = fks.left.objectType;
        fks.left.objectType = fks.right.objectType;
        fks.right.objectType = tmp;

        Assert.assertEquals("identity 已固化，不得随 left/right 编辑漂移，"
                        + "否则按名加载路径（下拉候选/OntologyLinker.load/linkTypeReference）全部断链",
                "paydetail_join_payinfo", linker.identityValue());
    }

    /**
     * 修改保存路径：identity 固化取「本次保存的 store key」而非派生名。
     *
     * <p>场景按本次线上 case 的修复形态构造：落盘文件仍是老名字 {@code paydetail_join_payinfo}，
     * 但内容里的 left/right 已被置换（派生名漂移成 {@code payinfo_join_paydetail}）——
     * 此时修改保存必须把 identity 固化成 store key（老文件名），绝不能固化漂移后的派生名。
     */
    @Test
    public void beforeSavedHookFreezesIdentityFromStoreKeyNotDerivedName() {
        DefaultOntologyLinker linker = buildLinker("payinfo", "paydetail");
        // 派生名已漂移
        Assert.assertEquals("payinfo_join_paydetail", linker.identityValue());

        Context turbineCtx = Mockito.mock(Context.class);
        Mockito.when(turbineCtx.get(UploadPluginMeta.KEY_PLUGIN_META))
                .thenReturn(UploadPluginMeta.create(Ontology.ONTOLOGY)
                        .putExtraParams(IdentityName.PLUGIN_IDENTITY_NAME, "paydetail_join_payinfo"));

        linker.beforeSaved(null, Optional.of(turbineCtx));

        Assert.assertEquals("identity 必须固化为本次保存的 store key（老文件名），"
                        + "而非漂移后的派生名",
                "paydetail_join_payinfo", linker.identityValue());
    }

    /**
     * 请求上下文里没有 plugin meta（如单测直调）：不固化，identityValue 继续回退派生名，
     * 留待下次真实落盘时再固化。
     */
    @Test
    public void beforeSavedHookWithoutMetaLeavesIdentityBlank() {
        DefaultOntologyLinker linker = buildLinker("payinfo", "paydetail");

        Context turbineCtx = Mockito.mock(Context.class);
        Mockito.when(turbineCtx.get(UploadPluginMeta.KEY_PLUGIN_META)).thenReturn(null);
        linker.beforeSaved(null, Optional.of(turbineCtx));

        Assert.assertNull(getFrozenName(linker));
        Assert.assertEquals("payinfo_join_paydetail", linker.identityValue());
    }

    /**
     * 完全无上下文（context 为 null）：钩子必须无副作用，且顶层 beforeSaved 原有职责
     * （盖 create 时间戳）不受影响。
     */
    @Test
    public void beforeSavedWithoutContextIsNoOpForIdentity() {
        long before = System.currentTimeMillis();
        DefaultOntologyLinker linker = buildLinker("payinfo", "paydetail");
        linker.beforeSaved(null, Optional.empty());

        Assert.assertNull(getFrozenName(linker));
        Assert.assertTrue("beforeSaved 必须仍然盖 create 时间戳", linker.getCreate() >= before);
    }

    /**
     * 按 XML 落盘形态组装 steps：RelationshipTypeSetter + RelationshipTypeObjectTypeForeignKeys。
     */
    private static DefaultOntologyLinker buildLinker(String leftObjType, String rightObjType) {
        DefaultOntologyLinker linker = new DefaultOntologyLinker();

        RelationshipTypeSetter typeSetter = new RelationshipTypeSetter();

        RelationshipTypeObjectTypeForeignKeys fks = new RelationshipTypeObjectTypeForeignKeys();
        LinkReference left = new LinkReference();
        left.objectType = leftObjType;
        left.targetField = "pay_id";
        LinkReference right = new LinkReference();
        right.objectType = rightObjType;
        right.targetField = "pay_id";
        fks.left = left;
        fks.right = right;
        fks.cardinality = "ONE_ONE";

        linker.setSteps(new OneStepOfMultiSteps[]{typeSetter, fks});
        return linker;
    }

    private static String getFrozenName(OntologyLinker linker) {
        try {
            Field field = OntologyLinker.class.getDeclaredField("identityName");
            field.setAccessible(true);
            return (String) field.get(linker);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static void setFrozenName(OntologyLinker linker, String val) {
        try {
            Field field = OntologyLinker.class.getDeclaredField("identityName");
            field.setAccessible(true);
            field.set(linker, val);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }
}
