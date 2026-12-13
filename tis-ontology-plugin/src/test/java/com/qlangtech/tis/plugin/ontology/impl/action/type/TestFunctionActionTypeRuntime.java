package com.qlangtech.tis.plugin.ontology.impl.action.type;

import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.FunctionBackedRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.FromParameterValueSource;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.PropertyMappingConfig;
import com.qlangtech.tis.plugin.ontology.impl.function.DefaultOntologyFunction;
import com.qlangtech.tis.plugin.ontology.impl.function.FunctionBody;
import com.qlangtech.tis.plugin.ontology.impl.function.FunctionInputParameter;
import com.qlangtech.tis.plugin.ontology.impl.function.FunctionMetadata;
import com.qlangtech.tis.plugin.ontology.impl.function.FunctionParamsSpec;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@link FunctionActionType#buildFunctionParamValues}：函数规则运行时的
 * 「形参映射行 → 实参」折算，形参 dataType 参与时间语义（colTypes 契约）。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/12
 */
public class TestFunctionActionTypeRuntime {

    /**
     * FromParameter 来源按形参名从表单值取实参；CURRENT_TIME 来源在 TIMESTAMP
     * 形参上产出时间语义的值（colTypes 生效），且不覆盖显式映射行。
     */
    @Test
    public void buildParamValuesResolvesMappingsWithTemporalTypes() {
        DefaultOntologyFunction function = buildFunction(
                param("a", OntologyType.STRING),
                param("ts", OntologyType.TIMESTAMP));

        FunctionBackedRule rule = new FunctionBackedRule();
        rule.functionId = "f1";
        PropertyMappingConfig fromForm = new PropertyMappingConfig();
        fromForm.target = "a";
        fromForm.source = new FromParameterValueSource("form_a");
        PropertyMappingConfig currentTime = new PropertyMappingConfig();
        currentTime.target = "ts";
        currentTime.source = new com.qlangtech.tis.plugin.ontology.impl.action.rule.CurrentTimeValueSource();
        rule.parameterMappings = List.of(fromForm, currentTime);

        Map<String, Object> formValues = new LinkedHashMap<>();
        formValues.put("form_a", "hello");
        formValues.put("irrelevant", "ignored");

        Map<String, Object> paramValues = FunctionActionType.buildFunctionParamValues(rule, function, formValues);

        Assert.assertEquals("hello", paramValues.get("a"));
        Object ts = paramValues.get("ts");
        Assert.assertTrue("TIMESTAMP 形参的 CURRENT_TIME 应产出时间语义的值（colTypes 契约）",
                ts instanceof java.util.Date);
    }

    /**
     * 映射行为 null（函数无入参配置）→ 空实参映射，invoke 内部再对已声明形参补 null。
     */
    @Test
    public void buildParamValuesToleratesNullMappings() {
        DefaultOntologyFunction function = buildFunction(param("a", OntologyType.STRING));
        FunctionBackedRule rule = new FunctionBackedRule();
        rule.functionId = "f1";
        rule.parameterMappings = null;

        Map<String, Object> paramValues =
                FunctionActionType.buildFunctionParamValues(rule, function, Map.of("a", "x"));
        Assert.assertTrue(paramValues.isEmpty());
    }

    // ==================== fixtures ====================

    private static DefaultOntologyFunction buildFunction(FunctionInputParameter... params) {
        FunctionMetadata metadata = new FunctionMetadata();
        metadata.name = "f_" + System.nanoTime();
        metadata.displayName = "测试函数";
        metadata.description = "unit test";

        FunctionParamsSpec paramsSpec = new FunctionParamsSpec();
        paramsSpec.inputParameters = Arrays.asList(params);
        paramsSpec.returnType = OntologyType.STRING;

        FunctionBody body = new FunctionBody();
        body.implementation = "a";

        DefaultOntologyFunction function = new DefaultOntologyFunction();
        try {
            Field field = com.qlangtech.tis.plugin.ontology.OntologyFunction.class
                    .getDeclaredField("stepsPlugin");
            field.setAccessible(true);
            field.set(function, new com.qlangtech.tis.extension.OneStepOfMultiSteps[]
                    {metadata, paramsSpec, body});
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return function;
    }

    private static FunctionInputParameter param(String name, OntologyType dataType) {
        FunctionInputParameter p = new FunctionInputParameter();
        p.name = name;
        p.dataType = dataType;
        return p;
    }
}
