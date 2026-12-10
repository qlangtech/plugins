package com.qlangtech.tis.plugin.ontology.impl.infer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.extension.IPropertyType;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.ds.CMeta;
import com.qlangtech.tis.plugin.ontology.impl.infer.InferenceParse.ValidationVerdict;
import com.qlangtech.tis.plugin.ontology.impl.infer.impl.LinkTypeInferenceParseCreatorFactory;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;

/**
 * verdict 字段的线格式序列化 + parsePostMCols 回程测试。
 *
 * <p>关键契约：{@code InferenceParseJsonSerializer} 六键白名单上新增的 4 键
 * （verdict/containmentRatio/joinRowFound/verdictReason）只在 verdict 非空时下发；
 * 表单回程 {@code parsePostMCols} 宽松解析，键缺失 → verdict=null。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/10
 */
public class TestInferenceParseVerdictSerDe {

    private static InferenceParse parseWithVerdict() {
        InferenceParse parse = new InferenceParse(7, DeserializeOntologyRes.InferBatch.LinkTypeBatch,
                "orders 关联 customers", InferenceParse.InferenceConfidence.High, "orders_join_customers",
                IEndTypeGetter.EndType.UnKnowStoreType, null, List.of());
        parse.setValidationResult(ValidationVerdict.Weak, 0.5, Boolean.FALSE, "连接查询无匹配行");
        return parse;
    }

    private static InferenceParse parseWithoutVerdict() {
        return new InferenceParse(8, DeserializeOntologyRes.InferBatch.LinkTypeBatch,
                "reason", InferenceParse.InferenceConfidence.Medium, "orders_join_customers",
                IEndTypeGetter.EndType.UnKnowStoreType, null, List.of());
    }

    @Test
    public void serializerEmitsExactlyFourVerdictKeys() {
        JSONObject json = JSON.parseObject(JSON.toJSONString(parseWithVerdict()));
        Assert.assertEquals(ValidationVerdict.Weak.token, json.getString(InferenceParse.KEY_VERDICT));
        Assert.assertEquals(0.5, json.getDoubleValue(InferenceParse.KEY_CONTAINMENT_RATIO), 1e-9);
        Assert.assertEquals(false, json.getBooleanValue(InferenceParse.KEY_JOIN_ROW_FOUND));
        Assert.assertEquals("连接查询无匹配行", json.getString(InferenceParse.KEY_VERDICT_REASON));
    }

    @Test
    public void legacyParseEmitsNoVerdictKeys() {
        JSONObject json = JSON.parseObject(JSON.toJSONString(parseWithoutVerdict()));
        Assert.assertNull(json.get(InferenceParse.KEY_VERDICT));
        Assert.assertNull(json.get(InferenceParse.KEY_CONTAINMENT_RATIO));
        Assert.assertNull(json.get(InferenceParse.KEY_JOIN_ROW_FOUND));
        Assert.assertNull(json.get(InferenceParse.KEY_VERDICT_REASON));
        // 六个基础键仍然在
        Assert.assertNotNull(json.get("id"));
        Assert.assertNotNull(json.get(InferenceParse.KEY_NAME));
        Assert.assertNotNull(json.get(InferenceParse.KEY_SELECTED));
    }

    /**
     * parsePostMCols 回程：verdict 键齐全 → 还原；键缺失 → null verdict。
     */
    @Test
    public void parsePostMColsRoundTrip() {
        LinkTypeInferenceParseCreatorFactory factory = new LinkTypeInferenceParseCreatorFactory();
        IPropertyType propertyType = Mockito.mock(IPropertyType.class);
        IControlMsgHandler msgHandler = Mockito.mock(IControlMsgHandler.class);
        Context context = Mockito.mock(Context.class);

        // ---- 带完整 verdict 键的 POST 线格式 ----
        JSONObject withVerdict = (JSONObject) JSON.parse(JSON.toJSONString(parseWithVerdict()));
        JSONArray cols1 = new JSONArray();
        cols1.add(withVerdict);
        CMeta.ParsePostMCols<InferenceParse> mcols1 = factory.parsePostMCols(propertyType, msgHandler, context, null, cols1);
        Assert.assertEquals(1, mcols1.writerCols.size());
        InferenceParse restored = mcols1.writerCols.get(0);
        Assert.assertEquals(ValidationVerdict.Weak, restored.getVerdict());
        Assert.assertEquals(0.5, restored.getContainmentRatio(), 1e-9);
        Assert.assertEquals(Boolean.FALSE, restored.getJoinRowFound());
        Assert.assertEquals("连接查询无匹配行", restored.getVerdictReason());
        Assert.assertFalse("序列化带出的 selected=false 原样还原", restored.isSelected());

        // ---- 键缺失（老前端/未验证候选）→ verdict null，不抛 ----
        JSONObject noVerdict = (JSONObject) JSON.parse(JSON.toJSONString(parseWithoutVerdict()));
        JSONArray cols2 = new JSONArray();
        cols2.add(noVerdict);
        CMeta.ParsePostMCols<InferenceParse> mcols2 = factory.parsePostMCols(propertyType, msgHandler, context, null, cols2);
        InferenceParse plain = mcols2.writerCols.get(0);
        Assert.assertNull(plain.getVerdict());
        Assert.assertNull(plain.getContainmentRatio());

        // ---- 未知 verdict token：宽松解析 → null，不抛 ----
        JSONObject badVerdict = (JSONObject) JSON.parse(JSON.toJSONString(parseWithoutVerdict()));
        badVerdict.put(InferenceParse.KEY_VERDICT, "bogus-token");
        JSONArray cols3 = new JSONArray();
        cols3.add(badVerdict);
        CMeta.ParsePostMCols<InferenceParse> mcols3 = factory.parsePostMCols(propertyType, msgHandler, context, null, cols3);
        Assert.assertNull(mcols3.writerCols.get(0).getVerdict());
    }
}
