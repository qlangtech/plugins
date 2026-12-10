package com.qlangtech.tis.plugin.ontology.workshop.model.variable;

import com.qlangtech.tis.extension.TISExtension;
import com.qlangtech.tis.ibatis.RowMap;
import com.qlangtech.tis.lang.TisException;
import com.qlangtech.tis.plugin.ontology.OntologyObjectType;
import com.qlangtech.tis.plugin.ontology.OntologyProperty;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationCriteria;
import com.qlangtech.tis.plugin.ontology.aggregation.AggregationResult;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectSetRowQuery;
import com.qlangtech.tis.plugin.ontology.impl.objtype.ObjectTypeBinding;
import com.qlangtech.tis.plugin.ontology.workshop.enums.VariableType;
import com.qlangtech.tis.plugin.ontology.workshop.model.WorkshopVariable;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.FunctionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.GroupMetricConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetGroupByConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.VariableDefinitionConfig;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * {@link VariableType#OBJECT_SET} —— 一组 Ontology 对象，含其属性与关系。
 *
 * <p>本类<b>没有自己的字段</b>：变量类型由 Java 类型承担，其余配置全部继承自
 * {@link WorkshopVariable}。可用哪些定义方式见
 * {@code VariableDefinitionConfig#TYPE_DEFINITIONS} 中本类型对应的那一行
 * —— 不在这里重复，避免矩阵出现第二份会过期的副本。
 *
 * @see ObjectSetDefinitionConfig
 */
public class ObjectSetVariable extends WorkshopVariable {

    private static final Logger logger = LoggerFactory.getLogger(ObjectSetVariable.class);

    /**
     * 本对象集对应对象类型的主键属性名；没有可推导的主键（函数计算 / 外部写入定义、
     * 或对象类型显式关闭主键）时返回 null。
     *
     * <p>消费方（ObjectTableWidget#get_data）据此把主键值另存为
     * {@link ObjectTypeBinding#KEY_ROW_IDENTITY}，交互侧不必猜主键列叫什么。
     */
    public String getIdentityPropName() {
        if (this.definitionConfig instanceof ObjectSetDefinitionConfig objSetCfg) {
            OntologyObjectType objectType = objSetCfg.loadObjectTypeDetail();
            return objectType.hasDisablePK() ? null : objectType.getPk().map(OntologyProperty::getName).orElse(null);
        }
        // 分组行集（ObjectSetGroupByConfig）等聚合定义也落这里返回 null：聚合行没有源行主键，
        // 行点击写回 activeObjectVar / Modify·Delete 规则链这类依赖 __rid 的交互对其不可用。
        return null;
    }

    public List<RowMap> executeQuery(ObjectTypeBinding.DataSourceQueryCriteria criteria) {
        // 分组行集定义：明细查询重解释为「GROUP BY 下推 + 别名重映射 + JVM 侧排序切片」，
        // 不经过 resolveDataSourceBinding（那只会解析上游 objectType 的绑定，与本定义无关）。
        // ⚠️ 分派必须在 applyConfiguredFilters 之前 —— 本定义自身没有静态过滤字段，
        // applyConfiguredFilters 对它本来也是静默 return。
        if (this.definitionConfig instanceof ObjectSetGroupByConfig groupByCfg) {
            return executeGroupByQuery(groupByCfg, criteria);
        }
        applyConfiguredFilters(criteria);
        return resolveDataSourceBinding().executeQuery(criteria);
    }

    /**
     * 「一次性取前 N 行」的薄封装，供卡片 / 图表类 widget 的 {@code get_data} 使用。
     *
     * <p>与 {@link #executeQuery} 的唯一差异是「criteria 由本方法构造」：调用方只需要给出
     * 要取的列与行数上限，不必各自拼 {@code page} / {@code pageSize} / 主键列 —— 那三样
     * 每写错一处都是静默的（页码不对取到空表、漏主键则 {@code __rid} 全空、少列则图表缺维度）。
     *
     * <p><b>仍然经 {@link #executeQuery} 落地</b>，因此静态过滤照常施加。不要另起一条直接调
     * {@code resolveDataSourceBinding().executeQuery()} 的路径 —— 那会让「对象集变量上配的过滤条件」
     * 在这类 widget 上静默失效，而表格类 widget 却正常，形成难以排查的不一致。
     *
     * @param targetCols 本次要取的列；不能为空
     * @param maxRows    行数上限，内部按 {@link ObjectSetRowQuery#clampMaxRows} 夹取
     * @return 已补好 {@link ObjectTypeBinding#KEY_ROW_IDENTITY} 的行
     */
    public List<RowMap> fetchRows(List<String> targetCols, int maxRows) {
        // 主键名要取两次会各读一遍本体定义（磁盘 + 缓存），这里只解析一次
        final String identityProp = getIdentityPropName();
        ObjectTypeBinding.DataSourceQueryCriteria criteria
                = ObjectSetRowQuery.createCriteria(targetCols, identityProp, maxRows);
        // ⚠️ __rid 由这里补而不是由 executeQuery 补 —— 后者对交互侧的保留键一无所知
        return ObjectSetRowQuery.decorateIdentity(executeQuery(criteria), identityProp);
    }

    /**
     * 统计该对象集的总行数（服务端分页用）。
     *
     * <p>与 {@link #executeQuery} 走同一条链路，只是落在 {@link ObjectTypeBinding#countQuery} 上。
     */
    public long countQuery(ObjectTypeBinding.DataSourceQueryCriteria criteria) {
        if (this.definitionConfig instanceof ObjectSetGroupByConfig groupByCfg) {
            return countGroupByQuery(groupByCfg, criteria);
        }
        applyConfiguredFilters(criteria);
        return resolveDataSourceBinding().countQuery(criteria);
    }

    /**
     * 按定义方式分派到绑定的数据源实现 —— {@link #executeQuery} / {@link #countQuery} 共用的那一段。
     *
     * <p>抽出来是为了让「哪些定义方式能取数」只有一个出处：两处各写一份的话，将来给
     * FunctionConfig 补上 schema 时极易只改一处，表现为「翻页能数出总数、却取不到行」这种
     * 一半好一半坏的状态。
     */
    private ObjectTypeBinding resolveDataSourceBinding() {
        if (this.definitionConfig instanceof ObjectSetDefinitionConfig objSetCfg) {
            OntologyObjectType objectType = objSetCfg.loadObjectTypeDetail();
            ObjectTypeBinding dataSourceBinding = objectType.getDataSourceBinding();
            if (!dataSourceBinding.hasBound()) {
                throw TisException.create("objectType:" + objectType.getName() + " has not bind dataSource");
            }
            return dataSourceBinding;

        } else if (this.definitionConfig instanceof FunctionConfig funcCfg) {
            // FunctionConfig 确实在 VariableDefinitionConfig.TYPE_DEFINITIONS 的 OBJECT_SET 行里（保持不动），
            // 但函数输出的 schema 目前没有被建模：FunctionConfig 只有自由文本 functionId 与 inputs，
            // FunctionImplementation.returnType 是标量白名单，没有任何本体对象类型的表达，
            // functionId 也未与 OntologyFunction 建立引用。因此这里取不到 List<OntologyProperty>，
            // 只能给出可执行的报错，引导用户改用对象集合定义，而不是返回一个静默的空列列表。
            throw new IllegalStateException("object set variable '" + this.getName() + "' is defined by function computation (functionId="
                    + funcCfg.functionId + "), the function's output schema is not modeled, can not derive column definitions."
                    + " To auto-fill columns from object properties, please change the variable's definition mode to 'ObjectSet Definition'.");
        } else {
            throw new IllegalStateException("illegal type:" + this.definitionConfig.getClass().getName()
                    + " support:" + VariableDefinitionConfig.definitionsOf(this.getVariableType()).stream().map(Class::getName).collect(Collectors.joining(",")));
        }
    }

    // ==========================================================================
    // 分组行集定义（{@link ObjectSetGroupByConfig}）的取数分支
    //
    // 明细查询被重解释为一次聚合下推：上游对象集变量.executeAggregation（其内部自动施加
    // 上游的静态过滤）→ 位置别名行重映射成 {groupCol, alias…} → JVM 侧排序与切片。
    // 聚合层不支持 ORDER BY/分页下推，排序切片只能在这层做（先例 ObjectSetOpsSource 内存排序）。
    // ==========================================================================

    /**
     * 分组行集的「明细查询」：构造 criteria → 转移运行时条件 → 上游聚合下推 → 重映射 → 排序 → 切页。
     *
     * <p>运行时条件已由 {@link #applyRuntimeFilters} 的 group-by 分支落在 incoming criteria 上
     * （表格 get_data 的调用顺序：applyRuntimeFilters → countQuery → setPage/orderBy → executeQuery），
     * 这里统一转移进 {@link AggregationCriteria}；上游静态过滤由
     * {@code upstream.executeAggregation} 内部自动施加，不在这里重复。
     */
    private List<RowMap> executeGroupByQuery(ObjectSetGroupByConfig groupByCfg,
                                             ObjectTypeBinding.DataSourceQueryCriteria criteria) {
        ObjectSetVariable upstream = groupByCfg.loadUpstreamVariable();
        AggregationCriteria agg = groupByCfg.buildAggregationCriteria();
        transferRuntimeFilters(criteria, agg);
        AggregationResult result = upstream.executeAggregation(agg);
        if (result.truncated()) {
            logger.warn("object set variable:'" + this.getName() + "' group-by rowset truncated at maxGroups:"
                    + agg.getMaxGroups() + ", rows beyond the cap are missing");
        }
        List<RowMap> rows = remapGroupByRows(result.rows(), groupByCfg, agg);
        sortGroupByRows(rows, groupByCfg, criteria);
        return slicePage(rows, criteria);
    }

    /**
     * 分组行集的总行数（= 分组数）。与 {@link #executeGroupByQuery} 重建同一份聚合条件
     * （含运行时条件转移；排序/页码对总数无意义，忽略）。
     *
     * <p>truncated 时真实分组数未知（只查回了前 maxGroups 组），总数<b>封顶上报</b>
     * {@code maxGroups} —— 分页条最多翻到该页，语义是「最多这么多」而不是谎报精确值。
     * 同一请求内 count 与 select 各跑一次聚合（ObjectTableWidget get_data 的既有结构），
     * 请求级 memo 是后续优化项，不在本版做。
     */
    private long countGroupByQuery(ObjectSetGroupByConfig groupByCfg,
                                   ObjectTypeBinding.DataSourceQueryCriteria criteria) {
        AggregationCriteria agg = groupByCfg.buildAggregationCriteria();
        transferRuntimeFilters(criteria, agg);
        AggregationResult result = groupByCfg.loadUpstreamVariable().executeAggregation(agg);
        return result.truncated() ? agg.getMaxGroups() : result.rows().size();
    }

    /**
     * 把 incoming 明细 criteria 上已施加的运行时条件转移到 {@link AggregationCriteria} 上
     * （WHERE 在 GROUP BY 之前生效：过滤的是<b>源行</b>，不是聚合结果——后者等价 HAVING，
     * 聚合层不支持）。
     */
    private static void transferRuntimeFilters(ObjectTypeBinding.DataSourceQueryCriteria from,
                                               AggregationCriteria to) {
        for (ObjectTypeBinding.FilterCriterion criterion : from.getFilters()) {
            to.addFilterCol(criterion.property());
            to.addFilter(criterion.property(), criterion.operator(), criterion.value());
        }
    }

    /**
     * 把聚合结果行（位置别名键 {@code c0}/{@code m{i}}）重映射成合成 schema 的键
     * （{@code groupCol} + 各指标 {@code alias}）。包内可见：单测直接构造行验证映射。
     *
     * <p>槽位用 {@link AggregationCriteria#metricIndex} 反查而不是按配置行顺位：绕过表单的
     * 坏配置里 (func,col) 重复被 criteria 去重时，两个别名会读到同一槽位（等值、不崩），
     * 而不是越界错位；新增的重复配置在保存期已被 {@code validateMetricRows} 拒绝。
     */
    static List<RowMap> remapGroupByRows(List<RowMap> aggRows, ObjectSetGroupByConfig groupByCfg,
                                         AggregationCriteria agg) {
        List<RowMap> rows = new ArrayList<>(aggRows.size());
        String groupCol = StringUtils.trimToNull(groupByCfg.groupCol);
        for (RowMap aggRow : aggRows) {
            RowMap row = new RowMap();
            if (groupCol != null) {
                row.put(groupCol, aggRow.get(AggregationCriteria.GROUP_ALIAS));
            }
            for (GroupMetricConfig metric : groupByCfg.resolveMetrics()) {
                if (metric == null || metric.aggregationType == null) {
                    continue;
                }
                String alias = StringUtils.trimToNull(metric.alias);
                if (alias == null) {
                    continue;
                }
                String slot = AggregationCriteria.metricAlias(
                        agg.metricIndex(metric.toAggregationFunc(), metric.isCount() ? null : metric.metricProperty()));
                row.put(alias, aggRow.get(slot));
            }
            rows.add(row);
        }
        return rows;
    }

    /**
     * JVM 侧排序（聚合层不支持 ORDER BY 下推）。排序列白名单 = 分组列 + 各指标 alias
     * —— 防注入边界与 {@code DataSourceQueryCriteria#setOrderBy} 同一口径：能参与排序的
     * 键只可能是本定义 schema 自己声明过的列。null 值恒排末尾（与方向无关）。
     */
    static void sortGroupByRows(List<RowMap> rows, ObjectSetGroupByConfig groupByCfg,
                                ObjectTypeBinding.DataSourceQueryCriteria criteria) {
        String orderByCol = StringUtils.trimToNull(criteria.getOrderByCol());
        if (orderByCol == null) {
            return;
        }
        Set<String> allowedCols = new HashSet<>();
        String groupCol = StringUtils.trimToNull(groupByCfg.groupCol);
        if (groupCol != null) {
            allowedCols.add(groupCol);
        }
        for (GroupMetricConfig metric : groupByCfg.resolveMetrics()) {
            String alias = metric == null ? null : StringUtils.trimToNull(metric.alias);
            if (alias != null) {
                allowedCols.add(alias);
            }
        }
        if (!allowedCols.contains(orderByCol)) {
            throw new IllegalArgumentException("orderByCol:'" + orderByCol
                    + "' is not a column of the grouped rowset, cols:" + allowedCols);
        }
        final boolean asc = criteria.isOrderByAsc();
        rows.sort((r1, r2) -> {
            Object v1 = r1.get(orderByCol), v2 = r2.get(orderByCol);
            if (v1 == v2) {
                return 0;
            }
            if (v1 == null) {
                return 1;
            }
            if (v2 == null) {
                return -1;
            }
            @SuppressWarnings({"unchecked", "rawtypes"})
            int cmp = ((Comparable) v1).compareTo(v2);
            return asc ? cmp : -cmp;
        });
    }

    /**
     * 对排好序的行集按页码切片（聚合层不支持分页下推）。page / pageSize 任一缺失或非法
     * 时不切片、整表返回（与 tis-ibatis 的分页语义一致：调用方没申请分页就不切）。
     */
    static List<RowMap> slicePage(List<RowMap> rows, ObjectTypeBinding.DataSourceQueryCriteria criteria) {
        Integer page = criteria.getPage();
        Integer pageSize = criteria.getPageSize();
        if (page == null || pageSize == null || page < 1 || pageSize < 1) {
            return rows;
        }
        int from = Math.min((page - 1) * pageSize, rows.size());
        int to = Math.min(from + pageSize, rows.size());
        return new ArrayList<>(rows.subList(from, to));
    }

    /**
     * 数据库端聚合：委托给已绑定的数据源。
     *
     * <p>与 {@link #getColsMeta()} 共用 {@link #resolveDataSourceBinding()}，
     * 因此 FunctionConfig 定义同样在这里给出可执行的报错，而不是静默返回空结果。
     */
    public AggregationResult executeAggregation(AggregationCriteria criteria) {
        if (this.definitionConfig instanceof ObjectSetGroupByConfig groupByCfg) {
            // 分组行集上再做聚合（图表/透视绑定它）等价「聚合的聚合」，聚合层不支持；数据源
            // 下拉谓词已把这类变量从图表侧排除，本分支只兜直连的误用，给出可执行的指引。
            throw new IllegalStateException("object set variable '" + this.getName()
                    + "' is a grouped rowset (groupCol=" + groupByCfg.groupCol
                    + "), aggregation pushdown over it is not supported;"
                    + " charts/pivots should bind to a raw object set variable (ObjectSet Definition) instead.");
        }
        applyConfiguredFilters(criteria);
        return resolveDataSourceBinding().executeAggregation(criteria);
    }

    /**
     * 把 {@link ObjectSetDefinitionConfig#filters} 里落盘的<b>静态</b>过滤条件施加到 criteria 上。
     *
     * <p>施加点放在本类的三个取数方法内部（{@link #executeQuery} / {@link #countQuery} /
     * {@link #executeAggregation}），而不是交给各个调用方 —— 这样「任何后端消费方都自动获得
     * 静态条件」只有一个出处。顺序上必须先施加、后解析数据源：{@link #resolveDataSourceBinding()}
     * 对未绑定数据源会抛，那条报错比「过滤条件配错」更该先出现。
     *
     * <p><b>幂等不在这里做</b>：{@code ObjectTableWidget#get_data} 用同一个 criteria 先
     * {@code countQuery} 再 {@code executeQuery}，本方法会被调用两次；重复的谓词由
     * {@link ObjectTypeBinding.DataSourceQueryCriteria#addFilter} 内建的去重丢掉。
     *
     * <p>定义方式不是 {@link ObjectSetDefinitionConfig} 时<b>静默 return</b>：{@code FunctionConfig}
     * 那条路要由 {@link #resolveDataSourceBinding()} 给出带指引的报错，在这里提前抛
     * ClassCastException 会把那句可执行的提示盖掉。分组行集（{@link ObjectSetGroupByConfig}）
     * 同样静默 return —— 它自身没有静态过滤字段，上游的静态条件由上游
     * {@code executeAggregation} 内部施加（在 {@code executeGroupByQuery} 里复用），
     * 在这里再施加会双份。
     */
    public void applyConfiguredFilters(ObjectTypeBinding.DataSourceQueryCriteria criteria) {
        if (!(this.definitionConfig instanceof ObjectSetDefinitionConfig objSetCfg)) {
            return;
        }
        List<ObjectTypeBinding.FilterCriterion> configured = objSetCfg.resolveFilterCriteria();
        if (configured.isEmpty()) {
            return;
        }
        Set<String> objectTypeCols = resolveObjectTypeColNames(objSetCfg);
        for (ObjectTypeBinding.FilterCriterion criterion : configured) {
            if (!objectTypeCols.contains(criterion.property())) {
                // 配置里的属性可能因本体改名而失效。跳过而不是抛：一个过期的静态条件不该让整张表报错
                logger.warn("object set variable:" + this.getName() + " filter property:'" + criterion.property()
                        + "' does not exist in objectType:" + objSetCfg.objectType + ", skipped");
                continue;
            }
            addFilter(criteria, criterion);
        }
    }

    /**
     * 把<b>中继</b>的运行时条件（{@code ObjectSetDefinitionConfig#filterVar} 指向的过滤变量的当前值，
     * 由前端随请求上送）施加到 criteria 上。
     *
     * <p>与 {@link #applyConfiguredFilters} 的差异只在「属性不存在时怎么办」：这里<b>抛</b>。
     * 属性名来自 HTTP 请求，静默跳过等于默默忽略错配（甚至恶意）的列名。多值算子
     * （{@code in_} / {@code inOrNull}）必须给集合，形态校验交给
     * {@link ObjectTypeBinding.DataSourceQueryCriteria#addFilter}。
     *
     * @param runtime 中继条件；空/null 时什么都不做
     */
    public void applyRuntimeFilters(ObjectTypeBinding.DataSourceQueryCriteria criteria,
                                    List<ObjectTypeBinding.FilterCriterion> runtime) {
        if (runtime == null || runtime.isEmpty()) {
            return;
        }
        if (this.definitionConfig instanceof ObjectSetDefinitionConfig objSetCfg) {
            applyRuntimeFilterCriteria(criteria, runtime, resolveObjectTypeColNames(objSetCfg),
                    "objectType:" + objSetCfg.objectType);
        } else if (this.definitionConfig instanceof ObjectSetGroupByConfig groupByCfg) {
            // 分组行集的运行时条件 = 源行 WHERE（在 GROUP BY 之前生效，过滤的是明细行）；
            // 白名单是<b>上游</b>对象类型的属性清单 —— alias 聚合列不可做过滤目标（等价 HAVING，
            // 聚合层不支持）。⚠️ 必须在这里施加而不是静默 return：静默 = 中继条件被丢弃，
            // 表现是「配了过滤变量但表格没按条件过滤」，与静态条件漏施是同一类静默失效。
            applyRuntimeFilterCriteria(criteria, runtime, groupByCfg.resolveUpstreamColNames(),
                    "upstream object set variable:" + groupByCfg.objectSetVariableId);
        } else {
            // 同 applyConfiguredFilters：其它定义方式不在这里抛，交给 resolveDataSourceBinding()
            // 给出带指引的报错，否则本方法的报错会把它盖掉。
        }
    }

    /**
     * 运行时条件施加的公共循环体：属性空白抛、不在白名单抛，然后
     * {@code addFilterCol + addFilter}（口径与拆出前逐行一致）。
     */
    private static void applyRuntimeFilterCriteria(ObjectTypeBinding.DataSourceQueryCriteria criteria,
                                                   List<ObjectTypeBinding.FilterCriterion> runtime,
                                                   Set<String> colWhitelist, String sourceDesc) {
        for (ObjectTypeBinding.FilterCriterion criterion : runtime) {
            String property = criterion == null ? null : StringUtils.trimToNull(criterion.property());
            if (property == null) {
                // 走这条链路的值全由本工程前端生成，出现空白就是 bug；静默跳过等于悄悄放宽过滤
                throw new IllegalArgumentException("runtime filter property can not be blank");
            }
            if (!colWhitelist.contains(property)) {
                throw new IllegalArgumentException("runtime filter property:'" + property
                        + "' does not exist in " + sourceDesc + ", cols:" + colWhitelist);
            }
            addFilter(criteria, new ObjectTypeBinding.FilterCriterion(property, criterion.operator(), criterion.value()));
        }
    }

    /**
     * 静态 / 中继两条路径共用的施加动作。
     *
     * <p>⚠️ 先 {@code addFilterCol} 再 {@code addFilter}：{@code addFilter} 的白名单只认
     * 「调用方自己声明过的列」，而过滤属性通常<b>不在</b>表格展示列里。为什么不直接把过滤列
     * 塞进 {@code targetCols}：那会让它进 SELECT，{@code DataSourceBinding#readRow} 按
     * targetCols 取值，于是每行都多带一个前端没申请过的键。
     *
     * <p>算子已经是枚举（{@code FilterOperator}），合法性由类型保证；{@code addFilter} 只再做
     * 「多值算子必须给集合」这一项形态校验，不在这里重复。
     */
    private static void addFilter(ObjectTypeBinding.DataSourceQueryCriteria criteria,
                                  ObjectTypeBinding.FilterCriterion criterion) {
        criteria.addFilterCol(criterion.property());
        criteria.addFilter(criterion.property(), criterion.operator(), criterion.value());
    }

    /**
     * 当前对象类型的属性名集合 —— 这一层才是过滤列真正的白名单。
     *
     * <p>不能省：{@code addFilterCol} 只是「调用方声明过的列」，若把请求里的 property 直接转手
     * 传给它，白名单就形同虚设（等于把防注入边界交给前端）。与
     * {@code AggregationPushdownPlanner#requireCol} 是同一个做法。
     */
    private static Set<String> resolveObjectTypeColNames(ObjectSetDefinitionConfig objSetCfg) {
        List<OntologyProperty> cols = objSetCfg.getColsMeta();
        Set<String> names = new HashSet<>();
        for (OntologyProperty col : cols) {
            names.add(col.getName());
        }
        return names;
    }

    /**
     * 属性清单（schema）。<b>本方法保持抛错</b>：取数路径（{@link #resolveDataSourceBinding}）
     * 与过滤列白名单需要一个可执行的错误，静默的空列清单会让那边表现成「查了但什么都没过滤」。
     *
     * <p>但<b>渲染候选</b>那条链路不该抛 —— 用户在「对象集变量」下拉里选中一个外部写入型变量
     * 是完全合法的配置，抛出会让整个 widget 配置表单 500。那一层的降级在
     * {@code WidgetOptionHelper#getObjectPropertyMetas}。
     *
     * @throws IllegalStateException 定义方式取不到 schema（{@code FunctionConfig} /
     *                               {@code ExternalInputConfig} 等）
     */
    public List<OntologyProperty> getColsMeta() {

        if (this.definitionConfig instanceof ObjectSetGroupByConfig groupByCfg) {
            // 分组行集：合成 schema（分组列 + 各指标别名列，类型按聚合语义推导）
            return groupByCfg.getColsMeta();
        } else if (this.definitionConfig instanceof ObjectSetDefinitionConfig objSetCfg) {
            return objSetCfg.getColsMeta();
        } else if (this.definitionConfig instanceof FunctionConfig funcCfg) {
            // FunctionConfig 确实在 VariableDefinitionConfig.TYPE_DEFINITIONS 的 OBJECT_SET 行里（保持不动），
            // 但函数输出的 schema 目前没有被建模：FunctionConfig 只有自由文本 functionId 与 inputs，
            // FunctionImplementation.returnType 是标量白名单，没有任何本体对象类型的表达，
            // functionId 也未与 OntologyFunction 建立引用。因此这里取不到 List<OntologyProperty>，
            // 只能给出可执行的报错，引导用户改用对象集合定义，而不是返回一个静默的空列列表。
            throw new IllegalStateException("object set variable '" + this.getName() + "' is defined by function computation (functionId="
                    + funcCfg.functionId + "), the function's output schema is not modeled, can not derive column definitions."
                    + " To auto-fill columns from object properties, please change the variable's definition mode to 'ObjectSet Definition'.");
        } else {
            throw new IllegalStateException("illegal type:" + this.definitionConfig.getClass().getName()
                    + " support:" + VariableDefinitionConfig.definitionsOf(this.getVariableType()).stream().map(Class::getName).collect(Collectors.joining(",")));
        }
    }

    @Override
    public VariableType getVariableType() {
        return VariableType.OBJECT_SET;
    }

    @TISExtension
    public static class DefaultDescriptor extends BasicDescriptor {

        public DefaultDescriptor() {
            super(VariableType.OBJECT_SET);
        }
    }
}
