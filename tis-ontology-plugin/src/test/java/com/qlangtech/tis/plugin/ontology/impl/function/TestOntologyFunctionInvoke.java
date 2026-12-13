package com.qlangtech.tis.plugin.ontology.impl.function;

import com.alibaba.citrus.turbine.Context;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.ontology.IOntologyFunctionInvoker;
import com.qlangtech.tis.plugin.ontology.OntologyType;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * {@link DefaultOntologyFunction#invoke} 契约 + 三步向导链条 + 测试用例参数行候选。
 *
 * <p>stepsPlugin 走反射注入（先例 {@code TestActionRelevantPayload#setSteps}）：裸单测
 * 没有 TIS 插件扫描上下文，{@code OntologyFunction#setSteps} 里的 {@code getDescriptor()}
 * 派生步数在无扫描环境不可用，与待验证的业务内核无关。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/12
 */
public class TestOntologyFunctionInvoke {

    /**
     * invoke 基本契约：实现代码是动态编译类 {@code invoke(Map<String,Object> params)} 的方法体，
     * 形参经 {@code params} map 访问，尾表达式即返回值。
     */
    @Test
    public void invokeEvaluatesGroovyWithNamedParams() {
        DefaultOntologyFunction function = buildFunction(
                params(param("a", OntologyType.INTEGER), param("b", OntologyType.INTEGER)),
                "params.a + params.b");

        Assert.assertEquals(3, ((Number) function.invoke(mapOf("a", 1, "b", 2))).intValue());
    }

    /**
     * 「调用方未提供但已声明的形参」取 null：{@code params} map 缺键语义天然得 null
     * （workshop 变量链路的既有保底，对所有调用方生效）。
     */
    @Test
    public void invokeFillsMissingDeclaredParamsAsNull() {
        DefaultOntologyFunction function = buildFunction(
                params(param("a", OntologyType.STRING)),
                "params.a == null ? 'na' : params.a");

        Assert.assertEquals("na", function.invoke(mapOf()));
    }

    /**
     * 实现代码为空是「不可执行」状态：显式可执行报错而不是静默返回 null。
     */
    @Test
    public void invokeBlankImplementationThrows() {
        DefaultOntologyFunction function = buildFunction(params(param("a", OntologyType.STRING)), null);
        try {
            function.invoke(mapOf("a", "x"));
            Assert.fail("blank implementation must throw");
        } catch (IllegalStateException expected) {
            Assert.assertTrue(expected.getMessage().contains("blank"));
        }
    }

    /**
     * 编译产物缓存（宿主是持有实现代码的 {@link FunctionBody}）：同一实例重复调用复用首次
     * 编译的 invoker（不再每次 new GroovyShell 重编译）。
     */
    @Test
    public void invokeCachesCompiledInvoker() {
        DefaultOntologyFunction function = buildFunction(
                params(param("a", OntologyType.INTEGER), param("b", OntologyType.INTEGER)),
                "params.a + params.b");

        function.invoke(mapOf("a", 1, "b", 2));
        FunctionBody body = bodyOf(function);
        Object first = readCacheField(body, "invoker");
        Assert.assertNotNull("首次调用后编译产物应已缓存在 FunctionBody 上", first);

        Assert.assertEquals(7, ((Number) function.invoke(mapOf("a", 3, "b", 4))).intValue());
        Assert.assertSame("重复调用必须复用缓存的编译产物",
                first, readCacheField(body, "invoker"));
    }

    /**
     * 实现代码变更触发重编译（同一实例上的自愈护栏路径；plugin store 更新路径走整体换新实例）。
     */
    @Test
    public void codeChangeTriggersRecompile() {
        DefaultOntologyFunction function = buildFunction(
                params(param("a", OntologyType.INTEGER)), "params.a + 1");
        Assert.assertEquals(2, ((Number) function.invoke(mapOf("a", 1))).intValue());
        FunctionBody body = bodyOf(function);
        String oldFqcn = (String) readCacheField(body, "compiledFqcn");

        body.implementation = "params.a + 2";

        Assert.assertEquals(3, ((Number) function.invoke(mapOf("a", 1))).intValue());
        Assert.assertEquals("实现代码变更后 compiledCode 快照应同步更新",
                "params.a + 2", readCacheField(body, "compiledCode"));
        Assert.assertNotEquals("实现代码变更必须换新编译类（类名带代码指纹）",
                oldFqcn, readCacheField(body, "compiledFqcn"));
    }

    /**
     * 编译产物继承 {@link AdapterOntologyFunctionInvoker}（实现
     * {@link IOntologyFunctionInvoker}），即用户代码嵌入的是其 {@code invoke} 方法体。
     */
    @Test
    public void generatedInvokerExtendsAdapter() {
        DefaultOntologyFunction function = buildFunction(
                params(param("a", OntologyType.STRING)), "params.a");
        function.invoke(mapOf("a", "x"));

        Object invoker = readCacheField(bodyOf(function), "invoker");
        Assert.assertTrue("编译产物必须是 AdapterOntologyFunctionInvoker 子类",
                invoker instanceof AdapterOntologyFunctionInvoker);
        Assert.assertTrue(invoker instanceof IOntologyFunctionInvoker);
    }

    /**
     * 测试用例实测链路（{@code FunctionBody#tryRunTestCases}）：可执行用例通过返回 null 且
     * 执行结果经 {@code addActionMessage} 推送；编译错误与用例执行异常分别返回带定位信息的报错文案。
     */
    @Test
    public void testCasesRunAndReport() {
        IControlMsgHandler msgHandler = org.mockito.Mockito.mock(IControlMsgHandler.class);
        Context context = org.mockito.Mockito.mock(Context.class);

        FunctionBody body = new FunctionBody();
        // 注意 as 优先级低于 +，必须显式括号，否则 "1"+"2" 拼接成 "12" 再转 int
        body.implementation = "(params.a as int) + (params.b as int)";
        body.testCases = java.util.Arrays.asList(
                testCase("price_times", inputs(input("a", "1"), input("b", "2"))));

        Assert.assertNull("可执行用例应全部通过（null = 无失败）",
                body.tryRunTestCases(msgHandler, context));
        // 用例执行结果推送：1 + 2 = 3
        org.mockito.Mockito.verify(msgHandler, org.mockito.Mockito.times(1))
                .addActionMessage(org.mockito.Mockito.eq(context), org.mockito.Mockito.eq("执行结果是:3"));

        // 编译错误：报「实现代码编译失败」
        body.implementation = "params.a +";
        String compileErr = body.tryRunTestCases(msgHandler, context);
        Assert.assertNotNull(compileErr);
        Assert.assertTrue("编译错误文案应带「编译失败」定位：" + compileErr,
                compileErr.contains("编译失败"));

        // 用例执行异常：报「测试用例 '<name>' 执行失败」
        body.implementation = "throw new RuntimeException('boom')";
        String caseErr = body.tryRunTestCases(msgHandler, context);
        Assert.assertNotNull(caseErr);
        Assert.assertTrue("执行异常文案应带用例名定位：" + caseErr,
                caseErr.contains("price_times") && caseErr.contains("boom"));
    }

    /**
     * 用例 inputs 行 → params map：paramName → value 字符串原样；paramName 为空的行跳过。
     */
    @Test
    public void buildCaseParamsFromInputs() {
        FunctionTestCase testCase = testCase("c1",
                inputs(input("a", "1"), input("b", null), input("", "ignored")));

        Map<String, Object> caseParams = FunctionBody.buildCaseParams(testCase);
        Assert.assertEquals(2, caseParams.size());
        Assert.assertEquals("1", caseParams.get("a"));
        Assert.assertNull("value 未填的输入行为显式 null 绑定", caseParams.get("b"));
        Assert.assertFalse("paramName 为空的行不进 params", caseParams.containsKey(""));
    }

    /**
     * implementation 字段经 extra-props 下发 {@code dftVal} 示例脚本，且示例本身可执行——
     * 锁住「默认脚本与执行契约不漂移」：编辑器给用户的示范必须是能直接跑通的 params 访问写法。
     */
    @Test
    public void dftImplementationScriptIsDispatchedAndExecutable() {
        // 1) Desc 构造器把 DFT_IMPLEMENTATION 下发到 extra-props 的 dftVal
        String dftVal = new FunctionBody.Desc().fieldExtraDescs
                .getProp(FunctionBody.KEY_IMPLEMENTATION).getProps()
                .getString(PluginExtraProps.KEY_DFTVAL_PROP);
        Assert.assertTrue("implementation 字段必须下发 dftVal 示例脚本",
                StringUtils.isNotBlank(dftVal));
        Assert.assertTrue("示例脚本必须演示 params map 访问写法", dftVal.contains("params."));

        // 2) 默认脚本零形参可执行：price/qty 均未绑定，Elvis 兜 0 → 0 * 0
        DefaultOntologyFunction emptyFunction = buildFunction(java.util.Collections.emptyList(),
                FunctionBody.DFT_IMPLEMENTATION);
        Assert.assertEquals(0.0, ((Number) emptyFunction.invoke(mapOf())).doubleValue(), 0.0001);

        // 3) 默认脚本带实参可执行：2 * 3
        DefaultOntologyFunction boundFunction = buildFunction(
                params(param("price", OntologyType.DOUBLE), param("qty", OntologyType.DOUBLE)),
                FunctionBody.DFT_IMPLEMENTATION);
        Assert.assertEquals(6.0, ((Number) boundFunction.invoke(mapOf("price", 2, "qty", 3))).doubleValue(), 0.0001);
    }

    /**
     * 三步链条：清单 3 步、next 链 Metadata → ParamsSpec → Body → 末步，
     * 与 {@code OntologyFunction#setSteps} 从清单推导期望长度同源。
     */
    @Test
    public void stepChainIsThreeSteps() {
        List<OneStepOfMultiSteps.BasicDesc> steps =
                new DefaultOntologyFunction.DefaultDesc().getStepDescriptionList();
        Assert.assertEquals("函数向导应为 3 步（Metadata/ParamsSpec/Implementation）", 3, steps.size());

        Optional<OneStepOfMultiSteps.BasicDesc> second = steps.get(0).nextPluginDesc(null);
        Assert.assertTrue(second.isPresent());
        Assert.assertEquals(FunctionParamsSpec.Desc.class, second.get().getClass());

        Optional<OneStepOfMultiSteps.BasicDesc> third = second.get().nextPluginDesc(null);
        Assert.assertTrue(third.isPresent());
        Assert.assertEquals(FunctionBody.Desc.class, third.get().getClass());

        Assert.assertFalse("第 3 步是末步", third.get().nextPluginDesc(null).isPresent());
        Assert.assertTrue(third.get().isFinalStep());
        Assert.assertEquals("Implementation", third.get().getStepDescription());
        Assert.assertEquals("ParamsSpec", second.get().getStepDescription());
    }

    /**
     * 测试用例参数行候选：候选 = 形参声明逐个成行，Option.value 与 identityValue()
     * 逐字一致、勾选态取自既有行 paramName 集合。
     */
    @Test
    public void testCaseInputCandidatesFromDeclaredParams() {
        List<FunctionInputParameter> declaredParams =
                params(param("report_id", OntologyType.INTEGER), param("city", OntologyType.STRING));

        List<Pair<Option, IPluginStore.MultiDescribleElement>> candidates =
                TestCaseInput.DftDescriptor.collectCandidates(declaredParams, setOf("city"));

        Assert.assertEquals(2, candidates.size());

        Pair<Option, IPluginStore.MultiDescribleElement> reportId = candidates.get(0);
        Assert.assertEquals("report_id", reportId.getKey().getValue());
        Assert.assertFalse(reportId.getKey().isChecked());
        Assert.assertEquals("report_id", reportId.getValue().identityValue());
        Assert.assertTrue(reportId.getValue() instanceof TestCaseInput);
        Assert.assertEquals("report_id", ((TestCaseInput) reportId.getValue()).paramName);

        Pair<Option, IPluginStore.MultiDescribleElement> city = candidates.get(1);
        Assert.assertEquals("city", city.getKey().getValue());
        Assert.assertTrue("既有行对应的候选应勾选", city.getKey().isChecked());
    }

    /**
     * 声明列表为 null（无参函数）→ 空候选，不抛异常。
     */
    @Test
    public void testCaseInputCandidatesDegradeOnNullParams() {
        Assert.assertTrue(TestCaseInput.DftDescriptor.collectCandidates(null, setOf()).isEmpty());
    }

    /**
     * TestCaseInput 子表单为 Table 视图，且列配置满足 Table 硬契约（至少一列 clickable，
     * 否则基类 getExtractProps 运行期抛 IllegalStateException——「只改 viewStyle 不配列」
     * 的回归在编译期查不出来，必须钉住）。
     */
    @Test
    public void testCaseInputDescriptorIsTableView() {
        TestCaseInput.DftDescriptor descriptor = new TestCaseInput.DftDescriptor();
        Assert.assertEquals(MultiDescribleElementSetSelector.MultiDescribleElementDescriptor.ViewStyle.Table,
                descriptor.viewStyle());

        List<MultiDescribleElementSetSelector.MultiDescribleElementDescriptor.ColConfig> cols =
                descriptor.colsConfig();
        Assert.assertEquals("paramName/value 两列", 2, cols.size());
        Assert.assertEquals("paramName", cols.get(0).getTitleKey());
        Assert.assertTrue("Table 视图至少一列 clickable", Boolean.TRUE.equals(cols.get(0).getClickable()));
    }

    // ==================== fixtures ====================

    private static DefaultOntologyFunction buildFunction(List<FunctionInputParameter> inputParameters,
                                                         String implementation) {
        FunctionMetadata metadata = new FunctionMetadata();
        metadata.name = "f_" + System.nanoTime();
        metadata.displayName = "测试函数";
        metadata.description = "unit test";

        FunctionParamsSpec paramsSpec = new FunctionParamsSpec();
        paramsSpec.inputParameters = inputParameters;
        paramsSpec.returnType = OntologyType.STRING;

        FunctionBody body = new FunctionBody();
        body.implementation = implementation;

        DefaultOntologyFunction function = new DefaultOntologyFunction();
        setSteps(function, new OneStepOfMultiSteps[]{metadata, paramsSpec, body});
        return function;
    }

    /**
     * 反射注入 stepsPlugin，绕开 {@code setSteps} 里的 descriptor 查找（裸单测无扫描上下文）。
     */
    private static void setSteps(DefaultOntologyFunction host, OneStepOfMultiSteps[] steps) {
        try {
            Field field = com.qlangtech.tis.plugin.ontology.OntologyFunction.class
                    .getDeclaredField("stepsPlugin");
            field.setAccessible(true);
            field.set(host, steps);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * 反射读编译产物缓存字段（invoker / compiledCode / compiledFqcn，宿主是 {@link FunctionBody}）。
     */
    private static Object readCacheField(Object holder, String fieldName) {
        try {
            Field field = holder.getClass().getDeclaredField(fieldName);
            field.setAccessible(true);
            return field.get(holder);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static FunctionBody bodyOf(DefaultOntologyFunction function) {
        return (FunctionBody) function.getMultiStepsSavedItems()[2];
    }

    private static FunctionTestCase testCase(String name, List<TestCaseInput> inputs) {
        FunctionTestCase testCase = new FunctionTestCase();
        testCase.name = name;
        testCase.inputs = inputs;
        return testCase;
    }

    private static List<TestCaseInput> inputs(TestCaseInput... rows) {
        return java.util.Arrays.asList(rows);
    }

    private static TestCaseInput input(String paramName, String value) {
        TestCaseInput row = new TestCaseInput();
        row.paramName = paramName;
        row.value = value;
        return row;
    }

    private static FunctionInputParameter param(String name, OntologyType dataType) {
        FunctionInputParameter p = new FunctionInputParameter();
        p.name = name;
        p.dataType = dataType;
        return p;
    }

    private static List<FunctionInputParameter> params(FunctionInputParameter... ps) {
        return java.util.Arrays.asList(ps);
    }

    private static java.util.Set<String> setOf(String... vals) {
        return new java.util.HashSet<>(java.util.Arrays.asList(vals));
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> map = new java.util.LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            map.put((String) kv[i], kv[i + 1]);
        }
        return map;
    }
}
