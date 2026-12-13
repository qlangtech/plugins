package com.qlangtech.tis.plugin.ontology.impl.action.rule;

import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.impl.function.FunctionInputParameter;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;

/**
 * {@code PropertyMappingConfig.DftDescriptor} 函数规则分支的候选拼装：
 * 候选 = 函数声明的形参逐个成行，默认来源 = 同名表单参数。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/12
 */
public class TestPropertyMappingFunctionCandidates {

    /**
     * 形参 → 候选行：target = 形参名、source 默认 FromParameter（同名表单参数）、
     * 勾选态取自既有映射行 target 集合。
     */
    @Test
    public void functionParamCandidatesWithSelectedState() {
        List<FunctionInputParameter> declaredParams = Arrays.asList(
                param("report_id", OntologyType.INTEGER),
                param("city", OntologyType.STRING),
                null,
                param("", OntologyType.STRING));

        List<Pair<Option, IPluginStore.MultiDescribleElement>> candidates =
                PropertyMappingConfig.DftDescriptor.buildFunctionParamCandidates(
                        declaredParams, new HashSet<>(Arrays.asList("city")));

        Assert.assertEquals("null/空名形参被跳过", 2, candidates.size());

        Pair<Option, IPluginStore.MultiDescribleElement> first = candidates.get(0);
        Assert.assertEquals("report_id", first.getKey().getValue());
        Assert.assertFalse(first.getKey().isChecked());
        Assert.assertTrue(first.getValue() instanceof PropertyMappingConfig);
        PropertyMappingConfig row = (PropertyMappingConfig) first.getValue();
        Assert.assertEquals("report_id", row.target);
        Assert.assertTrue("默认来源 = 同名表单参数", row.source instanceof FromParameterValueSource);
        Assert.assertEquals("report_id", ((FromParameterValueSource) row.source).parameterRef);

        Pair<Option, IPluginStore.MultiDescribleElement> second = candidates.get(1);
        Assert.assertTrue("既有映射行 target 应勾选", second.getKey().isChecked());
        Assert.assertEquals("city", ((PropertyMappingConfig) second.getValue()).target);
    }

    /**
     * 声明列表 null → 空候选不抛异常（无参函数配置映射表的合法形态）。
     */
    @Test
    public void nullDeclaredParamsDegradesToEmpty() {
        Assert.assertTrue(PropertyMappingConfig.DftDescriptor
                .buildFunctionParamCandidates(null, new HashSet<>()).isEmpty());
    }

    private static FunctionInputParameter param(String name, OntologyType dataType) {
        FunctionInputParameter p = new FunctionInputParameter();
        p.name = name;
        p.dataType = dataType;
        return p;
    }
}
