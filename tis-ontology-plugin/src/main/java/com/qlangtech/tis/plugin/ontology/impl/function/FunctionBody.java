/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.qlangtech.tis.plugin.ontology.impl.function;

import com.alibaba.citrus.turbine.Context;
import com.google.common.hash.Hashing;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.extension.util.GroovyShellEvaluate;
import com.qlangtech.tis.extension.util.GroovyShellUtil;
import com.qlangtech.tis.extension.util.PluginExtraProps;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.TextAreaContentMode;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.IOntologyFunctionInvoker;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;
import com.qlangtech.tis.util.IPluginContext;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.qlangtech.tis.extension.util.PluginExtraProps.KEY_DFTVAL_PROP;

/**
 * Function Step 3: 函数体（实现代码 + 测试用例）
 *
 * <p>这两个字段原先位于 Step 2（原 {@code FunctionImplementation}，现
 * {@link FunctionParamsSpec}）；拆分后 Step 2 专注函数签名（形参 + 返回类型），
 * 本步骤专注「函数做什么」，且测试用例的参数输入行
 * （{@link TestCaseInput}）可级联上一步 {@code FunctionParamsSpec.inputParameters}
 * 定义的形参出勾选候选。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/12
 * @see FunctionParamsSpec
 * @see TestCaseInput
 */
public class FunctionBody extends OneStepOfMultiSteps {

    public static final String KEY_IMPLEMENTATION = "implementation";

    /**
     * implementation 字段默认示例脚本：演示 {@code DefaultOntologyFunction} 的函数体编写契约
     * （形参经 {@code params} map 访问、Elvis 兜未绑定形参、尾表达式即返回值）。
     * 经 {@code Desc} 构造器以 extra-props {@code dftVal} 下发，前端新增模式下预填编辑器。
     * <p>内容与执行契约强关联——改函数执行语义时同步改这里（有单测锁定其可执行性）。
     */
    public static final String DFT_IMPLEMENTATION = """
            // 实现代码是 invoke(Map params) 方法体：形参经 params 访问（params.形参名 或 params['形参名']）
            // 尾表达式的值即返回值（写 return 也可以）；方法体内不能写 import，引用外部类用全限定名
            // 示例：假设第二步声明了形参 price、qty（未绑定或缺键按 0 计）；函数体内可用 getWorkshop()
            def price = (params.price ?: 0) as double
            def qty   = (params.qty ?: 0) as double
            price * qty
            """;

    /**
     * Groovy 实现代码：{@code invoke(Map<String,Object> params)} 方法的<b>方法体</b>——
     * 形参经 {@code params} map 访问（{@code params.形参名} / {@code params['形参名']}），
     * 方法体尾表达式的值即返回值；方法体内不能写 import，引用外部类用全限定名。
     */
    @FormField(ordinal = 0, type = FormFieldType.TEXTAREA, validate = {Validator.require})
    public String implementation;

    /**
     * 测试用例列表，可选。每个用例包含用例名和一组参数输入值。
     */
    @FormField(ordinal = 1, desClazz = FunctionTestCase.class, type = FormFieldType.MULTI_DESCRIBLE_PLUGIN)
    public List<FunctionTestCase> testCases;

    // ==================== 实现代码的编译产物缓存 ====================
    // 本步骤持有 implementation 源码，编译产物（继承 AdapterOntologyFunctionInvoker 的
    // Groovy 动态类实例）也归其所有：运行期 DefaultOntologyFunction#invoke 与向导
    // Desc#verify 的测试用例执行共用同一份缓存。transient：XStream 反序列化后为 null，
    // 首次 getInvoker 懒编译；宿主函数更新时 plugin store 整体换新实例，旧编译产物随之
    // GC 销毁。懒缓存模式参照 PropertyType#subDescFilter（volatile + 懒初始化）+ 双检锁。

    /**
     * 缓存的编译产物实例，见上方类注释
     */
    private transient volatile IOntologyFunctionInvoker invoker;

    /**
     * {@link #invoker} 编译所用的实现代码快照，自愈护栏：同一实例上实现代码被改则触发重编译
     */
    private transient volatile String compiledCode;

    /**
     * {@link #invoker} 编译产物 FQCN，重编译时用于从共享 {@code CustomerGroovyClassLoader} 类缓存逐出旧类
     */
    private transient volatile String compiledFqcn;

    /**
     * 懒编译 + 缓存 {@link #implementation} 对应的 invoker：实现代码为空显式报错；代码未变
     * 返回缓存实例；代码变更（或新实例首次调用）触发重编译，并逐出共享类缓存中的旧编译类
     * （机制同 {@code PropertyType#subDescFilter} 的 {@code GroovyShellEvaluate.createParamizerScript} 路径）。
     */
    public IOntologyFunctionInvoker getInvoker() {
        String code = this.implementation;
        if (StringUtils.isBlank(code)) {
            throw new IllegalStateException("implementation code is blank, nothing to execute");
        }
        IOntologyFunctionInvoker cached = this.invoker;
        if (cached != null && code.equals(this.compiledCode)) {
            return cached;
        }
        synchronized (this) {
            cached = this.invoker;
            if (cached != null && code.equals(this.compiledCode)) {
                return cached;
            }
            // 实现代码被更新：先逐出共享 CustomerGroovyClassLoader 类缓存中的旧编译类
            //（旧 invoker 实例随下方 this.invoker 覆写而不可达，GC 销毁）
            if (this.compiledFqcn != null) {
                GroovyShellUtil.evictCachedClass(this.compiledFqcn);
            }
            final String pkg = AdapterOntologyFunctionInvoker.class.getPackage().getName();
            // 类名带实现代码指纹：不同代码永不串共享类缓存；同码跨函数共享无害
            String className = "OntologyFuncInvoker_" + Hashing.sha256()
                    .hashString(code, StandardCharsets.UTF_8).toString().substring(0, 16);
            cached = compileInvoker(pkg, className, code);
            this.invoker = cached;
            this.compiledCode = code;
            this.compiledFqcn = pkg + "." + className;
            return cached;
        }
    }

    /**
     * 把实现代码包成 {@code invoke(Map<String,Object> params)} 方法体，动态编译为继承
     * {@link AdapterOntologyFunctionInvoker} 的类并实例化。
     */
    private IOntologyFunctionInvoker compileInvoker(String pkg, String className, String code) {
        String source = """
                package %s;
                import java.util.Map;
                class %s extends %s {
                    @Override
                    public Object invoke(Map<String, Object> params) {
                %s
                    }
                }
                """.formatted(pkg, className, AdapterOntologyFunctionInvoker.class.getSimpleName(), code);
        try {
            return GroovyShellEvaluate.createParamizerScript(AdapterOntologyFunctionInvoker.class, className, source);
        } catch (Exception e) {
            throw new IllegalStateException("implementation compile failed: "
                    + (e.getMessage() != null ? e.getMessage() : e.toString()), e);
        }
    }

    // ==================== 测试用例执行 ====================

    /**
     * 向导保存前实测：以 {@link #testCases} 逐用例执行实现代码，失败报在 implementation 字段上。
     *
     * @return 全部用例执行通过（无用例视为通过）
     */
    boolean verifyTestCases(IControlMsgHandler msgHandler, Context context) {
        String failedCaseMsg = tryRunTestCases(msgHandler, context);
        if (failedCaseMsg != null) {
            msgHandler.addFieldError(context, KEY_IMPLEMENTATION, failedCaseMsg);
            return false;
        }
        return true;
    }

    /**
     * 逐用例执行实现代码（供单测直测）：每个用例的执行结果经
     * {@code msgHandler.addActionMessage(context, "执行结果是:" + result)} 推送；
     * 失败以返回文案交给 {@link #verifyTestCases} 上报。
     *
     * @return 第一个失败用例的报错文案（编译错误 / 用例执行异常）；全部通过返回 {@code null}
     */
    String tryRunTestCases(IControlMsgHandler msgHandler, Context context) {
        IOntologyFunctionInvoker invoker;
        try {
            invoker = getInvoker();
        } catch (Exception e) {
            return "实现代码编译失败：" + (e.getMessage() != null ? e.getMessage() : e.toString());
        }
        if (this.testCases == null) {
            return null;
        }
        for (FunctionTestCase testCase : this.testCases) {
            if (testCase == null) {
                continue;
            }
            try {
                msgHandler.addActionMessage(context, "执行结果是:" + invoker.invoke(buildCaseParams(testCase)));
            } catch (Exception e) {
                return "测试用例 '" + testCase.name + "' 执行失败："
                        + (e.getMessage() != null ? e.getMessage() : e.toString());
            }
        }
        return null;
    }

    /**
     * 用例 {@code inputs} 行 → params map：{@code paramName → value}。value 为字符串原样传入
     * （类型变换语义由脚本自行处理，如 {@code as double}），未填的输入行为显式 null 绑定。
     */
    static Map<String, Object> buildCaseParams(FunctionTestCase testCase) {
        Map<String, Object> caseParams = new LinkedHashMap<>();
        if (testCase.inputs != null) {
            for (TestCaseInput input : testCase.inputs) {
                if (input != null && StringUtils.isNotEmpty(input.paramName)) {
                    caseParams.put(input.paramName, input.value);
                }
            }
        }
        return caseParams;
    }

    @Override
    public void processPreSaved(IPluginContext pluginContext, Context currentCtx,
                                OneStepOfMultiSteps[] preSavedStepPlugins) {
        // 保存当前步骤数据到上下文
        currentCtx.put(FunctionBody.class.getName(), this);
        super.processPreSaved(pluginContext, currentCtx, preSavedStepPlugins);
    }

    @TISExtension
    public static class Desc extends OneStepOfMultiSteps.BasicDesc {

        public Desc() {
            super();

            // implementation 字段是 Groovy 代码编辑器：extra-props 下发 mode=text/x-groovy，
            // 前端 tis-codemirror 据此启用语法高亮；dftVal 示例脚本预填编辑器（新增模式生效）
            PluginExtraProps.Props contentProp = this.fieldExtraDescs.getProp(KEY_IMPLEMENTATION);
            TextAreaContentMode.Groovy.setStyle(contentProp.getProps(), 20);
            contentProp.getProps().put(KEY_DFTVAL_PROP, DFT_IMPLEMENTATION);
        }

        @Override
        public String getStepDescription() {
            return "Implementation";
        }

        @Override
        protected boolean verify(IControlMsgHandler msgHandler, Context context, PostFormVals postFormVals) {
            // return super.verify(msgHandler, context, postFormVals);
            FunctionBody funcBody = postFormVals.newInstance();
            // 表单提交态实测：编译实现代码 + 逐用例执行 testCases（失败报在 implementation 字段上）
            return funcBody.verifyTestCases(msgHandler, context);
        }

        @Override
        public Step getStep() {
            return Step.Step3;
        }

        @Override
        public Optional<BasicDesc> nextPluginDesc(OneStepOfMultiSteps current) {
            // 这是最后一步
            return Optional.empty();
        }

        /**
         * 验证 implementation 字段
         */
        public boolean validateImplementation(IFieldErrorHandler msgHandler, Context context,
                                              String fieldName, String value) {
            if (StringUtils.isEmpty(value)) {
                msgHandler.addFieldError(context, fieldName, "函数实现代码不能为空");
                return false;
            }

            // 可以添加基本的 Groovy 语法检查
            // 暂时只检查是否为空

            return true;
        }
    }
}
