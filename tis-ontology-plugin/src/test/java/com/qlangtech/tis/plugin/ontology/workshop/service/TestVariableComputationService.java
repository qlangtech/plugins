package com.qlangtech.tis.plugin.ontology.workshop.service;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.plugin.ontology.AggregationFunc;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationResult;
import com.qlangtech.tis.plugin.ontology.impl.function.DefaultOntologyFunction;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.FunctionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.FunctionInputBindingConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetAggregationConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.StaticConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.NumericVariable;

import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.StringVariable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@link VariableComputationService} 的纯函数面：标量聚合 criteria 构造、标量提取、
 * 函数形参映射、Groovy 执行、分派错误。不碰本体上下文与数据库
 * （先例 {@code TestObjectSetGroupByConfig}）；聚合下推的执行链路本身由
 * {@code TestDataSourceBindingAggregation} 与分组查询单测覆盖。
 */
public class TestVariableComputationService {

    private static ObjectSetAggregationConfig aggConfig(ObjectSetAggregationConfig.AggregationType type,
                                                        String property) {
        ObjectSetAggregationConfig config = new ObjectSetAggregationConfig();
        config.objectSetVariableId = "chartxy_daily_report_set";
        config.aggregationType = type;
        config.propertyType = property;
        return config;
    }

    // ==================================================================
    // buildScalarAggregationCriteria
    // ==================================================================

    @Test
    public void sumCriteriaHasSingleMetricAndNoGroupKeys() {
        AggregationCriteria criteria = VariableComputationService
                .buildScalarAggregationCriteria(aggConfig(ObjectSetAggregationConfig.AggregationType.sum, "task_total"));

        Assert.assertEquals(Collections.singletonList(AggregationFunc.SUM),//
                criteria.getMetrics().stream().map(AggregationCriteria.Metric::func)
                        .collect(java.util.stream.Collectors.toList()));
        Assert.assertEquals(Collections.singleton("task_total"), new java.util.HashSet<>(criteria.getTargetCols()));
        Assert.assertTrue(criteria.getGroupKeys().isEmpty());
    }

    /** count 不依赖属性：metric 进得去、targetCols 保持为空 */
    @Test
    public void countCriteriaNeedsNoProperty() {
        AggregationCriteria criteria = VariableComputationService
                .buildScalarAggregationCriteria(aggConfig(ObjectSetAggregationConfig.AggregationType.count, null));
        Assert.assertEquals(1, criteria.getMetrics().size());
        Assert.assertEquals(AggregationFunc.COUNT, criteria.getMetrics().get(0).func());
        Assert.assertNull(criteria.getMetrics().get(0).property());
        Assert.assertTrue(criteria.getTargetCols().isEmpty());
    }

    @Test
    public void nonCountWithBlankPropertyIsRejected() {
        try {
            VariableComputationService.buildScalarAggregationCriteria(
                    aggConfig(ObjectSetAggregationConfig.AggregationType.min, "  "));
            Assert.fail("IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("propertyType"));
        }
    }

    // ==================================================================
    // extractScalarValue
    // ==================================================================

    @Test
    public void scalarReadFromMetricSlot0() {
        RowMap row = new RowMap();
        row.put(AggregationCriteria.metricAlias(0), 120);
        Assert.assertEquals(120, VariableComputationService
                .extractScalarValue(new AggregationResult(Collections.singletonList(row), false)));
    }

    @Test
    public void emptyRowsYieldNull() {
        Assert.assertNull(VariableComputationService
                .extractScalarValue(new AggregationResult(Collections.emptyList(), false)));
        Assert.assertNull(VariableComputationService.extractScalarValue(null));
    }

    // ==================================================================
    // buildFunctionParams
    // ==================================================================

    private static FunctionInputBindingConfig binding(String parameter, String variableId) {
        FunctionInputBindingConfig row = new FunctionInputBindingConfig();
        row.parameter = parameter;
        row.variableId = variableId;
        return row;
    }

    /** 「未绑定」是合法中间态：形参仍进映射、值取 null —— 缺键会变成 MissingPropertyException */
    @Test
    public void unboundParamStaysPresentWithNullValue() {
        FunctionConfig config = new FunctionConfig();
        config.functionId = "fn";
        config.inputs = Arrays.asList(binding("a", "src_a"), binding("b", null));

        JSONObject context = new JSONObject();
        context.put("src_a", 7);

        Map<String, Object> params = VariableComputationService.buildFunctionParams(config, context);
        Assert.assertEquals(2, params.size());
        Assert.assertEquals(7, params.get("a"));
        Assert.assertNull(params.get("b"));
    }

    @Test
    public void blankParameterRowSkippedAndNullContextTolerated() {
        FunctionConfig config = new FunctionConfig();
        config.inputs = Arrays.asList(binding("  ", "src_a"), binding("ok", "src"));
        Map<String, Object> params = VariableComputationService.buildFunctionParams(config, null);
        Assert.assertEquals(Collections.singletonMap("ok", null), params);
    }

    // ==================================================================
    // invokeFunction（Groovy，经 IOntologyFunctionInvoker 契约执行）
    // ==================================================================

    @Test
    public void scriptTailExpressionIsReturnValue() {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("a", 1);
        params.put("b", 2);
        Assert.assertEquals(3, VariableComputationService.invokeFunction(
                functionWithCode("a + b"), params));
    }

    @Test
    public void explicitReturnAndNullBindingWork() {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("a", null);
        Assert.assertEquals("empty", VariableComputationService.invokeFunction(
                functionWithCode("return a == null ? 'empty' : String.valueOf(a)"), params));
    }

    @Test
    public void scriptFailureIsWrappedAsIllegalState() {
        try {
            VariableComputationService.invokeFunction(functionWithCode("throw new RuntimeException('boom')"),
                    Collections.emptyMap());
            Assert.fail("IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("boom"));
        }
    }

    @Test
    public void blankCodeIsRejected() {
        try {
            VariableComputationService.invokeFunction(functionWithCode("   "), Collections.emptyMap());
            Assert.fail("IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("blank"));
        }
    }

    /**
     * 只含实现代码的最小函数实例（stepsPlugin 反射注入，裸单测无插件扫描上下文，
     * 先例 {@code TestActionRelevantPayload#setSteps}）。
     */
    private static DefaultOntologyFunction functionWithCode(String code) {
        com.qlangtech.tis.plugin.ontology.impl.function.FunctionMetadata metadata =
                new com.qlangtech.tis.plugin.ontology.impl.function.FunctionMetadata();
        metadata.name = "f_" + System.nanoTime();
        metadata.displayName = "测试函数";
        metadata.description = "unit test";
        com.qlangtech.tis.plugin.ontology.impl.function.FunctionParamsSpec paramsSpec =
                new com.qlangtech.tis.plugin.ontology.impl.function.FunctionParamsSpec();
        com.qlangtech.tis.plugin.ontology.impl.function.FunctionBody body =
                new com.qlangtech.tis.plugin.ontology.impl.function.FunctionBody();
        body.implementation = code;
        DefaultOntologyFunction function = new DefaultOntologyFunction();
        try {
            java.lang.reflect.Field field = com.qlangtech.tis.plugin.ontology.OntologyFunction.class
                    .getDeclaredField("stepsPlugin");
            field.setAccessible(true);
            field.set(function, new com.qlangtech.tis.extension.OneStepOfMultiSteps[]
                    {metadata, paramsSpec, body});
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return function;
    }

    // ==================================================================
    // loadUpstreamObjectSet / findVariable
    // ==================================================================

    private static ObjectSetVariable objectSetVariable(String name) {
        ObjectSetVariable variable = new ObjectSetVariable();
        variable.name = name;
        return variable;
    }

    private static NumericVariable numericVariable(String name) {
        NumericVariable variable = new NumericVariable();
        variable.name = name;
        return variable;
    }

    @Test
    public void upstreamResolvedByNormalizedName() {
        List<WorkshopVariable> moduleVariables = Arrays.asList(
                numericVariable("hhhhh"), objectSetVariable("ChartXY_Daily_Report_Set"));

        ObjectSetAggregationConfig config = aggConfig(ObjectSetAggregationConfig.AggregationType.sum, "task_total");
        config.objectSetVariableId = "chartxy_daily_report_set";
        Assert.assertSame(moduleVariables.get(1),
                VariableComputationService.loadUpstreamObjectSet(config, moduleVariables));
    }

    @Test
    public void nonObjectSetUpstreamIsRejected() {
        ObjectSetAggregationConfig config = aggConfig(ObjectSetAggregationConfig.AggregationType.sum, "task_total");
        // 上游名指向一个 NUMERIC 型变量：找到但类型不符
        config.objectSetVariableId = "hhhhh";
        List<WorkshopVariable> moduleVariables = Collections.singletonList(numericVariable("hhhhh"));
        try {
            VariableComputationService.loadUpstreamObjectSet(config, moduleVariables);
            Assert.fail("IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("not an OBJECT_SET variable"));
        }
    }

    @Test
    public void missingUpstreamIsRejected() {
        try {
            VariableComputationService.loadUpstreamObjectSet(
                    aggConfig(ObjectSetAggregationConfig.AggregationType.sum, "task_total"),
                    Collections.emptyList());
            Assert.fail("IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("not found in module"));
        }
    }

    @Test
    public void findVariableMatchesCaseInsensitively() {
        List<WorkshopVariable> moduleVariables = Collections.singletonList(numericVariable("hhhhh"));
        Assert.assertNotNull(VariableComputationService.findVariable(moduleVariables, "HHHHH"));
        Assert.assertNull(VariableComputationService.findVariable(moduleVariables, "other"));
    }

    // ==================================================================
    // computeValue 分派
    // ==================================================================

    /** 非 isBackendComputed 定义方式落到服务端计算即报错，且消息点名三种受支持类型 */
    @Test
    public void nonServerComputedDefinitionIsRejected() {
        StringVariable variable = new StringVariable();
        variable.name = "greeting";
        StaticConfig staticConfig = new StaticConfig();
        variable.definitionConfig = staticConfig;

        try {
            new VariableComputationService().computeValue(variable,
                    Collections.singletonList(variable), "domain-1", new JSONObject());
            Assert.fail("IllegalStateException expected");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains("not server-computed"));
        }
    }

    // ==================================================================
    // jsonSafeValue
    // ==================================================================

    @Test
    public void jsonSafeValuePassesScalarsAndFoldsOthersToString() {
        Assert.assertNull(VariableComputationService.jsonSafeValue(null));
        Assert.assertEquals(Long.valueOf(9L), VariableComputationService.jsonSafeValue(9L));
        Assert.assertEquals("txt", VariableComputationService.jsonSafeValue("txt"));
        Assert.assertEquals(Boolean.TRUE, VariableComputationService.jsonSafeValue(Boolean.TRUE));
        Assert.assertEquals("2026-12-06", VariableComputationService.jsonSafeValue("2026-12-06"));
        Assert.assertEquals("stub", VariableComputationService.jsonSafeValue(new Object() {
            @Override
            public String toString() {
                return "stub";
            }
        }));
    }
}
