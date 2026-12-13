package com.qlangtech.tis.plugin.ontology.impl.action;

import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.CurrentTimeValueSource;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.FromParameterValueSource;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.FunctionBackedRule;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.LiteralValueSource;
import com.qlangtech.tis.plugin.ontology.impl.action.rule.PropertyMappingConfig;
import com.qlangtech.tis.plugin.ontology.impl.action.type.FunctionActionType;
import com.qlangtech.tis.plugin.ontology.impl.action.type.ObjectActionType;
import com.qlangtech.tis.plugin.ontology.impl.action.type.SideEffectActionType;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.List;

/**
 * {@link DefaultOntologyAction#isFormless()} 规则组合判定。
 *
 * <p>workshop 按钮触发 Action 时后端以此判定下发 {@code formless} 标志，前端据此跳过
 * 运行时表单模态直接执行——无表单 Action 是一颗纯按钮。判定错一边的代价是「该弹表单的
 * 被直接执行」或「纯按钮弹出参数池报错死胡同」，两条路径都钉住。
 *
 * <p>stepsPlugin 走反射注入（先例 {@code TestOntologyFunctionInvoke#setSteps}）：裸单测
 * 没有 TIS 插件扫描上下文。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/13
 */
public class TestOntologyActionFormless {

    @Test
    public void formlessJudgment() {
        // 纯函数规则（无映射行）→ 无表单
        Assert.assertTrue(build(functionRule()).isFormless());

        // 函数规则映射全为写死值 / 系统时间 → 无表单
        Assert.assertTrue(build(functionRule(literal(), currentTime())).isFormless());

        // 函数规则有一条映射引用表单参数值 → 需要表单
        Assert.assertFalse(build(functionRule(fromParameter())).isFormless());

        // 纯副作用（收件人 / URL 全在规则里）→ 无表单
        Assert.assertTrue(build(sideEffect()).isFormless());

        // 自足函数 + 副作用混搭 → 无表单
        Assert.assertTrue(build(functionRule(literal()), sideEffect()).isFormless());

        // 含对象规则 → 需要表单（字段填写 / 对象身份选择发生在运行时表单）
        Assert.assertFalse(build(objectRule(), functionRule(literal())).isFormless());

        // 函数引用表单参数 + 副作用 → 需要表单
        Assert.assertFalse(build(functionRule(fromParameter()), sideEffect()).isFormless());
    }

    // ==================== fixtures ====================

    private static DefaultOntologyAction build(com.qlangtech.tis.plugin.ontology.impl.action.type.ActionType... rules) {
        ActionRuleSetter ruleSetter = new ActionRuleSetter();
        ruleSetter.actionTypes = List.of(rules);

        ActionMetadata metadata = new ActionMetadata();

        DefaultOntologyAction action = new DefaultOntologyAction();
        setSteps(action, new OneStepOfMultiSteps[]{metadata, ruleSetter});
        return action;
    }

    /**
     * 反射注入 stepsPlugin，绕开 {@code setSteps} 里的 descriptor 查找（裸单测无扫描上下文）。
     */
    private static void setSteps(DefaultOntologyAction action, OneStepOfMultiSteps[] steps) {
        try {
            Field field = com.qlangtech.tis.plugin.ontology.OntologyAction.class
                    .getDeclaredField("stepsPlugin");
            field.setAccessible(true);
            field.set(action, steps);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static FunctionActionType functionRule(PropertyMappingConfig... mappings) {
        FunctionActionType functionActionType = new FunctionActionType();
        FunctionBackedRule rule = new FunctionBackedRule();
        rule.parameterMappings = mappings.length == 0 ? null : List.of(mappings);
        functionActionType.functionRule = rule;
        return functionActionType;
    }

    private static SideEffectActionType sideEffect() {
        return new SideEffectActionType();
    }

    private static ObjectActionType objectRule() {
        return new ObjectActionType();
    }

    private static PropertyMappingConfig mapping(com.qlangtech.tis.plugin.ontology.impl.action.rule.ValueSourceConfig source) {
        PropertyMappingConfig config = new PropertyMappingConfig();
        config.source = source;
        return config;
    }

    private static PropertyMappingConfig literal() {
        return mapping(new LiteralValueSource());
    }

    private static PropertyMappingConfig currentTime() {
        return mapping(new CurrentTimeValueSource());
    }

    private static PropertyMappingConfig fromParameter() {
        return mapping(new FromParameterValueSource());
    }
}
