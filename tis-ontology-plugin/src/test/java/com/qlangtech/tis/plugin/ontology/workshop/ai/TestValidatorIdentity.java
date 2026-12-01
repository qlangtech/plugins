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
package com.qlangtech.tis.plugin.ontology.workshop.ai;

import com.alibaba.citrus.turbine.impl.DefaultContext;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.workshop.ai.ConfigValidator.IdentityRef;
import com.qlangtech.tis.plugin.ontology.workshop.ai.ConfigValidator.ValidationError;
import com.qlangtech.tis.runtime.module.misc.IFieldErrorHandler;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * step-14: ConfigValidator identity 校验测试。
 *
 * <p>不依赖 TIS 运行期（Validator 是枚举、pattern 是静态常量），任何环境真跑。
 * 「pattern 一致性」用例用<b>真实 {@link Validator#identity}</b> 交叉断言
 * ConfigValidator.AI_IDENTITY_PATTERN 与平台规则的对齐关系（子集性质），
 * 正则锚点取自 {@code ValidatorCommons.pattern_identity} /
 * {@code PATTERN_FORBID_START_WITH_NUMBER}，不凭记忆写正则。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/11/30
 */
public class TestValidatorIdentity {

    private static final ConfigValidator VALIDATOR = new ConfigValidator();

    private static List<String> ids(List<ValidationError> errors) {
        return errors.stream().map(ValidationError::instanceId).collect(Collectors.toList());
    }

    private static String messages(List<ValidationError> errors) {
        return errors.stream().map(ValidationError::message).collect(Collectors.joining("；"));
    }

    // ──────────────────── 合法清单 ────────────────────

    @Test
    public void testLegalSnakeCasePasses() {
        List<ValidationError> errors = VALIDATOR.validateIdentities(
                List.of("order_objects", "a", "order_table_2", "create_order"),
                Set.of(), "variable");
        Assert.assertTrue("合法 snake_case 应全部通过: " + messages(errors), errors.isEmpty());

        // 混合 kind 同样通过
        List<ValidationError> mixedKind = VALIDATOR.validateIdentities(
                List.of(new IdentityRef("order_objects", "variable"),
                        new IdentityRef("order_table", "widget")),
                Map.of());
        Assert.assertTrue(mixedKind.isEmpty());
    }

    // ──────────────────── 命名规范违规 ────────────────────

    @Test
    public void testNamingViolations() {
        List<IdentityRef> bad = List.of(
                new IdentityRef("orderObjects", "variable"),   // 驼峰
                new IdentityRef("订单对象", "variable"),        // 中文
                new IdentityRef("1order", "widget"),           // 数字开头
                new IdentityRef("", "widget"),                 // 空串
                new IdentityRef("   ", "variable"),            // 纯空白
                new IdentityRef("order-table", "widget"),      // 减号（平台合法，AI 约定不允许）
                new IdentityRef("OrderTable", "widget"));      // 大写（平台合法，AI 约定不允许）

        List<ValidationError> errors = VALIDATOR.validateIdentities(bad, Map.of());
        Assert.assertEquals("7 项违规各报一条", 7, errors.size());
        Assert.assertEquals(ids(errors), List.of("orderObjects", "订单对象", "1order", "", "   ", "order-table", "OrderTable"));

        String all = messages(errors);
        Assert.assertTrue("驼峰违规消息应可读: " + all, all.contains("orderObjects") && all.contains("snake_case"));
        Assert.assertTrue("中文违规应被拒: " + all, all.contains("订单对象"));
        Assert.assertTrue("数字开头违规应被拒: " + all, all.contains("1order"));
        Assert.assertTrue("空串应报「不能为空」: " + all, all.contains("不能为空"));
        Assert.assertTrue("减号违规消息应点名减号: " + all, all.contains("减号"));
        Assert.assertTrue("大写违规消息应点名为含大写: " + all, all.contains("OrderTable"));
    }

    // ──────────────────── 批内重复 ────────────────────

    @Test
    public void testBatchDuplicates() {
        List<IdentityRef> batch = List.of(
                new IdentityRef("order", "variable"),
                new IdentityRef("order", "variable"),
                new IdentityRef("order", "variable"),   // 同 kind 三连重
                new IdentityRef("order", "widget"));    // 跨 kind 同名：合法，不算重复
        List<ValidationError> errors = VALIDATOR.validateIdentities(batch, Map.of());

        Assert.assertEquals("重复的 id 只报一次（跨 kind 同名不报）", 1, errors.size());
        ValidationError dup = errors.get(0);
        Assert.assertEquals("order", dup.instanceId());
        Assert.assertTrue("消息应含重复次数: " + dup.message(), dup.message().contains("3 次"));
        Assert.assertTrue("消息应指明 kind: " + dup.message(), dup.message().contains("variable"));
        Assert.assertTrue("消息应给出修改方向: " + dup.message(), dup.message().contains("去重"));
    }

    // ──────────────────── 与存量撞名 ────────────────────

    @Test
    public void testCollisionWithExisting() {
        Map<String, Set<String>> existing = new HashMap<>();
        existing.put("variable", Set.of("order_objects", "customer_objects"));
        existing.put("widget", Set.of("order_table"));

        List<ValidationError> errors = VALIDATOR.validateIdentities(
                List.of(new IdentityRef("order_objects", "variable"),
                        new IdentityRef("order_table", "widget"),
                        new IdentityRef("fresh_id", "widget")),
                existing);

        Assert.assertEquals(2, errors.size());
        String all = messages(errors);
        Assert.assertTrue("撞名消息应指明 kind: " + all, all.contains("已有 variable 实例重名"));
        Assert.assertTrue(all.contains("已有 widget 实例重名"));
        Assert.assertFalse("合法项不得误报: " + all, all.contains("fresh_id"));
    }

    /**
     * 跨 kind 同名是合法的（分属独立 store）：variable 叫 order、widget 也叫 order，
     * 只要各自 kind 的存量不含该名，就不报错。
     */
    @Test
    public void testSameIdAcrossKindsIsLegal() {
        Map<String, Set<String>> existing = new HashMap<>();
        existing.put("variable", Set.of("other_var"));
        existing.put("widget", Set.of("other_widget"));

        List<ValidationError> errors = VALIDATOR.validateIdentities(
                List.of(new IdentityRef("order", "variable"), new IdentityRef("order", "widget")),
                existing);
        Assert.assertTrue("跨 kind 同名不应报错: " + messages(errors), errors.isEmpty());
    }

    // ──────────────────── 混合场景：多条错误并存 ────────────────────

    @Test
    public void testMixedErrorsCoexist() {
        Map<String, Set<String>> existing = Map.of("variable", Set.of("stock_var"));

        List<ValidationError> errors = VALIDATOR.validateIdentities(
                List.of(new IdentityRef("BadName", "variable"),      // 命名违规
                        new IdentityRef("dup", "variable"),          // 批内重复（2 次）
                        new IdentityRef("dup", "variable"),
                        new IdentityRef("stock_var", "variable"),    // 存量撞名
                        new IdentityRef("fine_id", "variable")),     // 合法
                existing);

        Assert.assertEquals(3, errors.size());
        Assert.assertEquals("错误顺序：命名 → 批内重复 → 存量撞名",
                List.of("BadName", "dup", "stock_var"), ids(errors));

        // 每条消息自含违规值与修改方向（修复环回喂 LLM 可读）
        Map<String, String> byId = errors.stream().collect(Collectors.toMap(
                ValidationError::instanceId, ValidationError::message));
        Assert.assertTrue(byId.get("BadName").contains("snake_case"));
        Assert.assertTrue(byId.get("dup").contains("2 次"));
        Assert.assertTrue(byId.get("stock_var").contains("重名"));
    }

    // ──────────────────── pattern 一致性（代码锚点）────────────────────

    /**
     * 与真实 {@link Validator#identity} 的对齐断言：
     * <ul>
     *   <li>本类<b>接受</b>的 identity 必然也过平台校验（子集性质）——保证生成实例
     *       在平台自身（如 {@code WorkshopVariable.name} 的 identity 校验）不会被打回；</li>
     *   <li>平台<b>合法</b>但违反 AI 约定的值（大写/减号）平台放行、本类打回——
     *       这是「AI 约定比平台更严」的有意分歧，不是对齐缺口。</li>
     * </ul>
     */
    @Test
    public void testAlignmentWithPlatformIdentityValidator() {
        IFieldErrorHandler msgHandler = Mockito.mock(IFieldErrorHandler.class);
        DefaultContext context = new DefaultContext();

        List<String> aiAccepted = List.of("order_objects", "a", "order_table_2", "create_order");
        for (String id : aiAccepted) {
            Assert.assertTrue("本类应接受: " + id,
                    ConfigValidator.AI_IDENTITY_PATTERN.matcher(id).matches());
            // 平台锚点：pattern_identity=[A-Z\\da-z_\\-]+ 且 ^\\D 开头（ValidatorCommons 原文）
            Assert.assertTrue("平台 Validator.identity 应放行: " + id,
                    Validator.identity.validate(msgHandler, context, "f", id));
            Assert.assertTrue("本类端到端应放行: " + id,
                    VALIDATOR.validateIdentities(List.of(new IdentityRef(id, "variable")), Map.of()).isEmpty());
        }

        // 平台合法（字母数字下划线减号 + 非数字开头）、但违反 AI snake_case 约定 → 本类打回
        for (String platformLegal : List.of("Order-Table", "order-table", "OrderTable")) {
            Assert.assertTrue("平台应放行（对照基线）: " + platformLegal,
                    Validator.identity.validate(msgHandler, context, "f", platformLegal));
            Assert.assertFalse("AI 约定应打回: " + platformLegal,
                    ConfigValidator.AI_IDENTITY_PATTERN.matcher(platformLegal).matches());
        }

        // 平台本身也拒的：中文 / 数字开头 / 特殊字符
        for (String platformIllegal : List.of("订单", "1order", "or der")) {
            Assert.assertFalse("平台应拒: " + platformIllegal,
                    Validator.identity.validate(msgHandler, context, "f", platformIllegal));
            List<ValidationError> errs = VALIDATOR
                    .validateIdentities(List.of(new IdentityRef(platformIllegal, "variable")), Map.of());
            Assert.assertEquals("本类也应拒: " + platformIllegal, 1, errs.size());
        }

        // 空串：平台 guardNotBlank 放行（require 负责拦）、本类显式打回（生成上下文不允许空 identity）
        Assert.assertTrue(Validator.identity.validate(msgHandler, context, "f", ""));
        Assert.assertFalse(VALIDATOR
                .validateIdentities(List.of(new IdentityRef("", "variable")), Map.of()).isEmpty());
    }

    // ──────────────────── 单 kind 便捷入口 ────────────────────

    @Test
    public void testSingleKindOverload() {
        List<ValidationError> errors = VALIDATOR.validateIdentities(
                List.of("order_objects", "Bad_Name", "order_objects"),
                Set.of("order_objects"), "variable");

        Assert.assertEquals(3, errors.size());
        Function<ValidationError, String> byId = ValidationError::instanceId;
        Assert.assertEquals(ids(errors), List.of("Bad_Name", "order_objects", "order_objects"));
        Assert.assertTrue("便捷入口同样报批内重复: " + messages(errors),
                messages(errors).contains("重复出现 2 次"));
        Assert.assertTrue("便捷入口同样报存量撞名: " + messages(errors),
                messages(errors).contains("已有 variable 实例重名"));
    }

    /** existingIds 传 null 视同无存量（step-16 首次生成到空模块的场景） */
    @Test
    public void testNullExistingTreatedAsEmpty() {
        List<ValidationError> errors = VALIDATOR.validateIdentities(
                List.of("order_objects"), null, "variable");
        Assert.assertTrue("null 存量应视为空集: " + messages(errors), errors.isEmpty());
    }
}
