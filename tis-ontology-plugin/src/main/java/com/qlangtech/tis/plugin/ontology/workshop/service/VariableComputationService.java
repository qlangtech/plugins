package com.qlangtech.tis.plugin.ontology.workshop.service;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.OntologyFunction;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationResult;
import com.qlangtech.tis.plugin.ontology.impl.function.DefaultOntologyFunction;
import com.qlangtech.tis.plugin.ontology.impl.function.FunctionInputParameter;
import com.qlangtech.tis.plugin.ontology.workshop.exception.VariableNotFoundException;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.FunctionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.FunctionInputBindingConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetAggregationConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.SQLQueryConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.VariableDefinitionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.variable.ObjectSetVariable;
import groovy.lang.Binding;
import groovy.lang.GroovyShell;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Workshop 变量的<b>服务端计算服务</b> —— {@code variable_compute} 端点
 * （{@code WorkshopModule.DefaultDescriptor#doVariableCompute}）的计算内核。
 *
 * <h3>服务边界：只算 {@code isBackendComputed() == true} 的三种定义方式</h3>
 * 前后端分工是 {@link VariableDefinitionConfig#isBackendComputed()} 的既有契约（设计文档
 * 03-variable-system.md），本服务是它的后端一侧落地：
 * <ul>
 *   <li><b>Function</b>（{@link FunctionConfig}）：加载本体函数
 *       （{@code Ontology.loadFunctionDetail}），按 {@code inputs} 绑定行把上游变量值
 *       （请求方上送的 {@code context}）折成形参 → 实参映射，Groovy 执行函数实现代码；</li>
 *   <li><b>ObjectSet Aggregation</b>（{@link ObjectSetAggregationConfig}）：解析上游对象集变量，
 *       构造无分组键的单指标 {@link AggregationCriteria} 下推（上游静态过滤由
 *       {@code ObjectSetVariable#executeAggregation} 内部自动施加，与分组定义的聚合链路同源）；</li>
 *   <li><b>SQL Query</b>（{@link SQLQueryConfig}）：配置上未建模数据源绑定
 *       （{@code sqlTemplate} 没有可解析的执行目标），当前给出可执行的报错而不是静默空值
 *       —— 先例 {@code ObjectSetVariable#resolveDataSourceBinding} 对 FunctionConfig 输出
 *       schema 未建模时的处理口径。</li>
 * </ul>
 * 其余定义方式（static / object-property / object-set-definition / variable-transformation /
 * external-input / object-set-group-by）值由前端计算、或不产生标量值（分组行集的明细由各
 * widget 的 {@code get_data} 现取），请求落到本服务即报错说明。
 *
 * <h3>context（上游变量值快照）</h3>
 * {@code variable_compute} 的请求方（前端 {@code VariableService.computeBackend}）把被计算变量
 * 的全部上游依赖当前值折叠成一个 {@code {变量名: 值}} 的 JSON 对象随请求上送；本服务<b>只读
 * context、不递归计算</b>——依赖变量的计算与循环依赖判定（DAG / 调用链）留在前端，服务端
 * 重复建模一套拓扑排序只会与前端依赖图形成两份会漂移的真相。
 *
 * <p>纯函数面（criteria 构造、参数映射、标量提取、Groovy 执行）声明为 static 供单测直测
 * （先例 {@code ObjectSetGroupByConfig#buildAggregationCriteria}），不碰本体上下文。
 */
public class VariableComputationService {

    private static final Logger logger = LoggerFactory.getLogger(VariableComputationService.class);

    /**
     * 函数脚本执行超时（毫秒）。渲染期 Groovy（{@code GroovyFieldScriptBridge}）是 3 秒——
     * 那是表单渲染延迟敏感路径；变量计算在数据链路上，放宽到 10 秒，但必须有界：
     * 死循环脚本不能拖死请求线程。
     */
    static final long SCRIPT_TIMEOUT_MS = 10_000L;

    /**
     * Groovy 评估专用线程池（daemon、按需建线程）：脚本在独立线程执行，
     * 超时后请求线程不被挂住（先例 {@code GroovyFieldScriptBridge#scriptExecutor}）。
     */
    private static final ExecutorService groovyExecutor = Executors.newCachedThreadPool((r) -> {
        Thread t = new Thread(r, "workshop-variable-func-eval");
        t.setDaemon(true);
        return t;
    });

    // ==================================================================
    //  入口
    // ==================================================================

    /**
     * 按名字解析模块内变量并计算其值。
     *
     * @param ontologyDomainId 本体域 id
     * @param moduleName       Workshop 模块名（请求参数键 {@code workshop}）
     * @param variableName     被计算变量名（按 {@link WorkshopVariable#normalizeName} 归一化匹配）
     * @param context          上游变量值快照（{@code {变量名: 值}}）；null 等价空映射
     * @return 计算结果（JSON 安全标量）；无数据（聚合空集）时为 null
     * @throws VariableNotFoundException 变量在模块内不存在
     * @throws IllegalStateException     定义方式不受支持 / 配置残缺 / 脚本执行失败
     */
    public Object computeValue(String ontologyDomainId, String moduleName,
                               String variableName, JSONObject context) {
        List<WorkshopVariable> moduleVariables = WorkshopVariable.loadAll(ontologyDomainId, moduleName);
        WorkshopVariable variable = findVariable(moduleVariables, variableName);
        if (variable == null) {
            throw new VariableNotFoundException("Variable not found: " + variableName
                    + " in module '" + moduleName + "' in domain '" + ontologyDomainId + "'");
        }
        return computeValue(variable, moduleVariables, ontologyDomainId, context);
    }

    /**
     * 按 {@code definitionConfig} 具体类型分派的计算内核。
     * 包内可见：单测绕开磁盘装载直测分派与各计算分支。
     */
    Object computeValue(WorkshopVariable variable, List<WorkshopVariable> moduleVariables,
                        String ontologyDomainId, JSONObject context) {
        Objects.requireNonNull(variable, "param variable can not be null");
        VariableDefinitionConfig config = variable.getDefinitionConfig();
        if (config instanceof FunctionConfig funcCfg) {
            return computeFunction(funcCfg, ontologyDomainId, context);
        }
        if (config instanceof ObjectSetAggregationConfig aggCfg) {
            return computeAggregation(aggCfg, moduleVariables);
        }
        if (config instanceof SQLQueryConfig sqlCfg) {
            return computeSQLQuery(sqlCfg);
        }
        throw new IllegalStateException("variable '" + variable.getName() + "' definition '"
                + (config == null ? "null" : config.getClass().getSimpleName())
                + "' is not server-computed, only function / object-set-aggregation / sql-query"
                + " are computed by backend (see VariableDefinitionConfig#isBackendComputed)");
    }

    /**
     * 按归一化名在模块变量列表里找变量（{@code deleteVariable} 同款匹配口径）。
     */
    static WorkshopVariable findVariable(List<WorkshopVariable> moduleVariables, String variableName) {
        String normalized = WorkshopVariable.normalizeName(variableName);
        if (normalized == null) {
            return null;
        }
        for (WorkshopVariable v : moduleVariables) {
            if (v != null && normalized.equals(WorkshopVariable.normalizeName(v.getName()))) {
                return v;
            }
        }
        return null;
    }

    // ==================================================================
    //  Function
    // ==================================================================

    /**
     * 函数计算：{@code Ontology.loadFunctionDetail} 显式按域加载（域 id 取自请求参数，
     * 不依赖线程上下文）→ 形参 → 实参映射 → Groovy 执行实现代码。
     */
    private Object computeFunction(FunctionConfig config, String ontologyDomainId, JSONObject context) {
        String functionId = StringUtils.trimToNull(config.functionId);
        if (functionId == null) {
            throw new IllegalStateException("functionId is blank, can not load ontology function");
        }
        OntologyFunction function = Ontology.loadFunctionDetail(ontologyDomainId, functionId);
        if (!(function instanceof DefaultOntologyFunction defaultFunc)) {
            throw new IllegalStateException("function '" + functionId + "' is not a '"
                    + DefaultOntologyFunction.class.getSimpleName() + "' instance, impl:"
                    + (function == null ? "null(function not found)" : function.getClass().getName()));
        }

        Map<String, Object> params = buildFunctionParams(config, context);
        // 函数签名在变量配置保存后又新增了形参的场景：配置行缺落，补 null 保证脚本里
        // 引用该形参拿到的是确定的 null 而不是 MissingPropertyException
        if (defaultFunc.getInputParameters() != null) {
            for (FunctionInputParameter param : defaultFunc.getInputParameters()) {
                if (param != null && StringUtils.isNotEmpty(param.name)
                        && !params.containsKey(param.name)) {
                    params.put(param.name, null);
                }
            }
        }

        logger.info("compute workshop variable value by function:'{}', params:{}", functionId, params.keySet());
        return jsonSafeValue(executeFunctionCode(defaultFunc.getImplementationCode(), params));
    }

    /**
     * {@code inputs} 绑定行 → 形参 → 实参映射（纯函数）。
     *
     * <p>行上的 {@code variableId} 是上游变量<b>名</b>，实参取自请求方上送的 {@code context}；
     * 「未绑定」是合法中间态（{@code variableId} 无 require 校验），此时该形参取值为
     * <b>null 且仍进映射</b>——缺键会让脚本里的引用变成 MissingPropertyException，
     * 而不是可预期的 null。
     */
    static Map<String, Object> buildFunctionParams(FunctionConfig config, JSONObject context) {
        Map<String, Object> params = new LinkedHashMap<>();
        if (config.inputs == null) {
            return params;
        }
        for (FunctionInputBindingConfig row : config.inputs) {
            if (row == null || StringUtils.isBlank(row.parameter)) {
                continue;
            }
            String srcVariable = StringUtils.trimToNull(row.variableId);
            params.put(row.parameter.trim(), //
                    (srcVariable == null || context == null) ? null : context.get(srcVariable));
        }
        return params;
    }

    /**
     * 执行函数实现代码（Groovy）。
     *
     * <p><b>调用约定</b>：形参以同名变量注入脚本绑定（含取值为 null 的未绑定形参），
     * 脚本<b>最后一个表达式的值</b>即返回值（{@code evaluate} 语义，{@code return} 与
     * 尾表达式皆可）。实现在独立线程评估并限时（{@link #SCRIPT_TIMEOUT_MS}），死循环
     * 脚本按超时收敛为可执行报错。
     */
    static Object executeFunctionCode(String code, Map<String, Object> params) {
        if (StringUtils.isBlank(code)) {
            throw new IllegalStateException("function implementation code is blank, nothing to execute");
        }
        Binding binding = new Binding();
        params.forEach(binding::setVariable);

        Future<Object> future = groovyExecutor.submit(() -> new GroovyShell(binding).evaluate(code));
        try {
            return future.get(SCRIPT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new IllegalStateException("function script execution exceeded timeout ("
                    + SCRIPT_TIMEOUT_MS + " ms)");
        } catch (java.util.concurrent.ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new IllegalStateException("function script execution failed: " + cause.getMessage(), cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("function script execution interrupted", e);
        }
    }

    // ==================================================================
    //  ObjectSet Aggregation
    // ==================================================================

    /**
     * 标量聚合计算：解析上游对象集变量 → 构造单指标、无分组键的下推条件 → 执行 → 提取标量。
     */
    private Object computeAggregation(ObjectSetAggregationConfig config, List<WorkshopVariable> moduleVariables) {
        ObjectSetVariable upstream = loadUpstreamObjectSet(config, moduleVariables);
        AggregationCriteria criteria = buildScalarAggregationCriteria(config);
        AggregationResult result = upstream.executeAggregation(criteria);
        return jsonSafeValue(extractScalarValue(result));
    }

    /**
     * 解析 {@code objectSetVariableId} 指向的上游变量（须是本模块内的
     * {@link ObjectSetVariable}）。
     *
     * <p>在<b>请求参数给定的模块</b>变量列表里解析，不走
     * {@code WorkshopVariable.loadDetail}（那条路依赖线程上下文里的 extra param，本端点
     * 的寻址参数是显式上送的）—— 与 {@code ObjectSetGroupByConfig#loadUpstreamVariable}
     * 同语义、不同取数通道。
     */
    static ObjectSetVariable loadUpstreamObjectSet(ObjectSetAggregationConfig config,
                                                   List<WorkshopVariable> moduleVariables) {
        String upstreamName = StringUtils.trimToNull(config.objectSetVariableId);
        if (upstreamName == null) {
            throw new IllegalStateException("objectSetVariableId is blank, can not resolve upstream object set variable");
        }
        WorkshopVariable upstream = findVariable(moduleVariables, upstreamName);
        if (upstream == null) {
            throw new IllegalStateException("upstream variable:'" + upstreamName + "' not found in module");
        }
        if (!(upstream instanceof ObjectSetVariable objSetVar)) {
            throw new IllegalStateException("variable:'" + upstreamName + "' is not an OBJECT_SET variable, impl:"
                    + upstream.getClass().getName());
        }
        return objSetVar;
    }

    /**
     * 构造标量聚合下推条件（纯函数）：无分组键（全表标量聚合形态，先例
     * {@code ObjectSetGroupByConfig#buildAggregationCriteria} 的空 groupCol 分支）、单指标。
     * count 不依赖属性（{@code propertyType} 可任选）；其余必须有非空属性。
     */
    static AggregationCriteria buildScalarAggregationCriteria(ObjectSetAggregationConfig config) {
        Objects.requireNonNull(config, "param config can not be null");
        ObjectSetAggregationConfig.AggregationType aggregationType = config.aggregationType;
        if (aggregationType == null) {
            throw new IllegalStateException("aggregationType is blank (XStream 反序列化不走字段初值，坏行兜底)"
                    + ", can not build aggregation criteria");
        }
        AggregationCriteria criteria = new AggregationCriteria();
        if (aggregationType == ObjectSetAggregationConfig.AggregationType.count) {
            criteria.addMetric(aggregationType.toAggregationFunc(), null);
            return criteria;
        }
        String property = StringUtils.trimToNull(config.propertyType);
        if (property == null) {
            throw new IllegalStateException("propertyType is blank, aggregationType:" + aggregationType
                    + " requires a non-blank property");
        }
        criteria.addTargetCol(property);
        criteria.addMetric(aggregationType.toAggregationFunc(), property);
        return criteria;
    }

    /**
     * 从聚合结果提取标量：无分组键的单指标聚合至多返回一行，值在指标槽位
     * {@code metricAlias(0)}；空结果行集（空集聚合 COUNT 也会有 SQL 层的一行，
     * 防御性按 null 处理）。
     */
    static Object extractScalarValue(AggregationResult result) {
        if (result == null || result.rows().isEmpty()) {
            return null;
        }
        return result.rows().get(0).get(AggregationCriteria.metricAlias(0));
    }

    // ==================================================================
    //  SQL Query
    // ==================================================================

    /**
     * SQL 查询计算。配置上只有 {@code sqlTemplate} + 参数绑定，<b>没有建模执行目标</b>
     * （数据源 / 物理表绑定），当前无法安全执行——给可执行的报错而不是静默空值
     * （先例 {@code ObjectSetVariable#resolveDataSourceBinding} 对 FunctionConfig 输出
     * schema 未建模时的口径）。补齐执行通道需要先给 {@link SQLQueryConfig} 增加数据源
     * 绑定建模，属于独立的设计增量。
     */
    private Object computeSQLQuery(SQLQueryConfig config) {
        throw new IllegalStateException("SQL Query definition ('" + StringUtils.trimToEmpty(config.sqlTemplate)
                + "') has no modeled execution target (dataSource binding),"
                + " backend compute for sql-query is not supported yet");
    }

    // ==================================================================
    //  值的 JSON 安全化
    // ==================================================================

    /**
     * 计算结果 → {@code bizresult.value} 的 JSON 安全标量：null / Number / String / Boolean
     * 原样透传（聚合下推产出的 BigDecimal / Long 等 JDBC 数值类型都在 Number 里），
     * 日期时间等其余类型折叠为字符串——fastjson 对它们有各自的序列化口径，透传会在
     * {@code value} 上引入非标量形态，前端 {@code res.bizresult?.value} 只消费标量。
     */
    static Object jsonSafeValue(Object val) {
        if (val == null || val instanceof Number || val instanceof String || val instanceof Boolean) {
            return val;
        }
        return String.valueOf(val);
    }
}
