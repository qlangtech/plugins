package com.qlangtech.tis.plugin.ontology.workshop.widget;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.ValueChangePipe;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.workshop.TisPluginFormTestSupport;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.TimelineWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.AbstractEventColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.AbstractTitleMode;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.CustomTitleMode;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.DefaultEventColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.EventDisplayProperty;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.ObjectTitleMode;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.PropertyTitleMode;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.StaticEventColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.timeline.TimelineLayer;
import com.qlangtech.tis.plugin.utils.InputColor;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Timeline 多图层配置结构（Widget / Layer / EventDisplayProperty / EventColor）的回归测试。
 *
 * <p>对齐 Palantir Timeline（多图层合并单时间轴）的改造中，把若干「编译器不报错、但会让
 * 表单或取数静默出错」的失败模式钉住：
 * <ol>
 *   <li><b>旧的单数据源形态复活</b>：顶层 {@code dataSourceVar} / {@code mode} 已随多图层
 *       改造删除，复活会让数据源绑定出现两个真值来源。见 {@link #widgetOwnsOnlyLayerLevelFields()}</li>
 *   <li><b>级联断开</b>：{@code timestampField} / {@code titleProperty} /
 *       {@code displayProperties[].property} 的候选必须随图层 {@code dataSourceVar} 级联；
 *       级联要求 primary 与目标同层扁平。见 {@link #layerPropertyCascadesFromDataSourceVar()}</li>
 *   <li><b>SELECTABLE 未注册候选</b>：会让 DescriptorsJSON.getSelectOptions 直接抛、
 *       整张表单打不开。见 {@link #layerPropertyCascadesFromDataSourceVar()} 与
 *       {@link #eventDisplayPropertyContract()}</li>
 *   <li><b>枚举 dftVal 写成中文 label</b>：前端新建预选失败，必填项要手工选一次才能保存。
 *       见 {@link #enumDefaultsMatchJavaInitialValues()}</li>
 *   <li><b>get_data 白名单漏 layers</b>：widget.layers 恒为 null 且不报错，
 *       时间线永远空。见 {@link #layersAndEventOrderAreInGetDataWhitelist()}</li>
 * </ol>
 */
public class TestTimelineStructure {

  // ==================================================================
  // Widget 顶层
  // ==================================================================

  /**
   * Widget 顶层只应持有图层列表与两个展示级开关；旧的单数据源形态不得复活。
   */
  @Test
  public void widgetOwnsOnlyLayerLevelFields() {
    Assert.assertEquals("TimelineWidget 顶层应只有 layers / eventOrder / showLegend / maxEvents；"
            + "顶层 dataSourceVar 已下沉到图层，mode（left/right/alternate）已随多图层单轴形态删除",
      Set.of("layers", "eventOrder", "showLegend", "maxEvents"),
      declaredFormFields(TimelineWidget.class));

    Assert.assertTrue("Timeline 应支持多图层",
      List.class.isAssignableFrom(fieldType(TimelineWidget.class, "layers")));
    Assert.assertEquals("layers 的元素类型应是 TimelineLayer",
      TimelineLayer.class, desClazzOf(TimelineWidget.class, "layers"));
    Assert.assertTrue("layers 必填（没有图层的时间线没有任何内容）",
      Arrays.asList(formFieldOf(TimelineWidget.class, "layers").validate())
        .contains(Validator.require));

    // eventOrder / showLegend：服务端排序读 eventOrder，showLegend 纯前端
    Assert.assertEquals("eventOrder 必须是 ENUM（固定二选一）",
      FormFieldType.ENUM, formFieldOf(TimelineWidget.class, "eventOrder").type());
    Assert.assertEquals("showLegend 用 Boolean + ENUM（先例 ObjectListWidget.autoSelectActiveObject）",
      Boolean.class, fieldType(TimelineWidget.class, "showLegend"));

    // 旧字段不得复活
    Set<String> fields = declaredFormFields(TimelineWidget.class);
    Assert.assertFalse("顶层 dataSourceVar 应已删除（数据源绑定归图层）", fields.contains("dataSourceVar"));
    Assert.assertFalse("mode 应已删除（多图层合并单轴后节点位置语义不复存在）", fields.contains("mode"));
  }

  /**
   * 枚举 / 布尔字段的表单初值（json dftVal）必须与 Java 初值同值、且可被后端解析。
   *
   * <p>三条通路（json 预选 / Java 字段初值 / readResolve 回填）指向同一个默认值，
   * 见 {@code ChartXYWidget#orientation} 字段注释的完整论证。
   */
  @Test
  public void enumDefaultsMatchJavaInitialValues() {
    JSONObject json = formResourceOf(TimelineWidget.class);

    String orderDftVal = json.getJSONObject("eventOrder").getString("dftVal");
    Assert.assertEquals("eventOrder.dftVal 必须是枚举常量名，而不是选项说明文字",
      TimelineWidget.EventOrder.NEWEST_FIRST.name(), orderDftVal);
    Assert.assertEquals("dftVal 必须能被 Enum.valueOf 解析（否则保存时报非法枚举值）",
      TimelineWidget.EventOrder.NEWEST_FIRST, TimelineWidget.EventOrder.valueOf(orderDftVal));

    Assert.assertTrue("showLegend.dftVal 必须是布尔字面量 true（Boolean 不是自定义枚举，"
        + "先例 ObjectListWidget.json 的 autoSelectActiveObject）",
      json.getJSONObject("showLegend").getBoolean("dftVal"));

    TimelineWidget widget = new TimelineWidget();
    Assert.assertEquals("Java 初值应与 json dftVal 一致",
      TimelineWidget.EventOrder.NEWEST_FIRST, widget.eventOrder);
    Assert.assertEquals("Java 初值应与 json dftVal 一致", Boolean.TRUE, widget.showLegend);

    // maxEvents 的 json dftVal 是数字字面量，与 Java 初值同值
    Assert.assertEquals("maxEvents.dftVal 必须与 Java 初值同值（数字字面量）",
      (long) TimelineWidget.DEFAULT_MAX_EVENTS,
      json.getJSONObject("maxEvents").getLongValue("dftVal"));
  }

  /**
   * {@code maxEvents} 的夹取三分支：null / 非法值 → 默认，超硬顶 → 饱和，合法值原样。
   *
   * <p>白名单若漏掉 maxEvents，字段恒为 null —— 上限配置静默失效、永远回落默认值。
   * resolveMaxEvents 的兜底让它不炸，但配置形同虚设，故白名单断言独立存在（见
   * {@link #layersAndEventOrderAreInGetDataWhitelist()}）。
   */
  @Test
  public void maxEventsIsClamped() {
    TimelineWidget widget = new TimelineWidget();
    widget.maxEvents = null;
    Assert.assertEquals("null → 默认 50（XStream 不跑字段初值的兜底）",
      TimelineWidget.DEFAULT_MAX_EVENTS, widget.resolveMaxEvents());

    widget.maxEvents = 0;
    Assert.assertEquals("0 → 默认 50（0 会静默变成一条都取不到）",
      TimelineWidget.DEFAULT_MAX_EVENTS, widget.resolveMaxEvents());

    widget.maxEvents = TimelineWidget.MAX_EVENTS_LIMIT + 1;
    Assert.assertEquals("超硬顶 → 饱和夹取（不是抛，同 clampMaxRows 口径）",
      TimelineWidget.MAX_EVENTS_LIMIT, widget.resolveMaxEvents());

    widget.maxEvents = 5;
    Assert.assertEquals("合法值原样", 5, widget.resolveMaxEvents());
  }

  // ==================================================================
  // TimelineLayer
  // ==================================================================

  /**
   * 图层字段集合与关键形态：数据源与时间属性同层扁平（级联的硬前提）、
   * 标题三态已多态化（titleProperty/customTitle 下沉子类）、选中写回允许留空。
   */
  @Test
  public void layerCarriesDataBindingAndTitleTriad() {
    Assert.assertEquals("TimelineLayer 字段集合应与设计一致"
            + "（titleProperty/customTitle 已下沉到 PropertyTitleMode/CustomTitleMode 子类）",
      Set.of("title", "dataSourceVar", "timestampField", "titleMode",
        "displayProperties", "eventColor", "selectionVar", "timeFormat"),
      declaredFormFields(TimelineLayer.class));

    Assert.assertTrue("title 是 identity（图层列表的行身份）",
      formFieldOf(TimelineLayer.class, "title").identity());
    Assert.assertTrue("title 必填", Arrays.asList(formFieldOf(TimelineLayer.class, "title").validate())
      .contains(Validator.require));

    // 级联硬前提：primary 与目标都是同层扁平的普通 String 字段
    Assert.assertEquals("dataSourceVar 是级联 primary，必须是普通字符串字段（不得下沉子表单）",
      String.class, fieldType(TimelineLayer.class, "dataSourceVar"));
    Assert.assertEquals("dataSourceVar 必须可选",
      FormFieldType.SELECTABLE, formFieldOf(TimelineLayer.class, "dataSourceVar").type());
    Assert.assertEquals("timestampField 必须是 SELECTABLE：INPUTTEXT 时级联结果无处落地",
      FormFieldType.SELECTABLE, formFieldOf(TimelineLayer.class, "timestampField").type());
    Assert.assertTrue("timestampField 必填（事件没有时间无法上时间轴）",
      Arrays.asList(formFieldOf(TimelineLayer.class, "timestampField").validate())
        .contains(Validator.require));

    // titleMode 已多态化：宿主声明抽象基类类型（这是 TIS 渲染 impl 选择器的前提）
    Assert.assertEquals("titleMode 应声明为抽象基类类型（多态）",
      AbstractTitleMode.class, fieldType(TimelineLayer.class, "titleMode"));

    // 选中写回：留空合法（Palantir 的 Active object 本就是 Optional）
    Assert.assertEquals("selectionVar 必须是 SELECTABLE（候选是当前 Module 的 OBJECT_SET 变量）",
      FormFieldType.SELECTABLE, formFieldOf(TimelineLayer.class, "selectionVar").type());
    Assert.assertFalse("selectionVar 允许留空（留空即不启用选中写回）",
      Arrays.asList(formFieldOf(TimelineLayer.class, "selectionVar").validate())
        .contains(Validator.require));
  }

  /**
   * 事件标题三态多态：抽象零字段基类 + 三个子类各持自己的字段。
   *
   * <p>由平铺 ENUM + 两个旁挂字段改造而来 —— 那种形态下「选了对象标题却还留着自定义文本」
   * 的落盘状态是合法的，渲染端必须靠纪律「严格按 mode 忽略另两个字段」。多态化后该状态
   * 在类型层面不可表示。范式照 {@code chartxy.AbstractLegendConfig} / {@code AbstractLayerType}。
   */
  @Test
  public void titleModeIsPolymorphicAndSubclassesOwnTheirFields() throws Exception {
    assertAbstractParentWithNoFields(AbstractTitleMode.class);

    // 三个子类的字段切分：ObjectTitleMode 零字段 / PropertyTitleMode 持标题属性 / CustomTitleMode 持文本
    Assert.assertEquals("对象标题子类应是零字段（取主键行值，列由后端 identityProp 下发）",
      0, declaredFormFields(ObjectTitleMode.class).size());
    Assert.assertNull("零字段的 ObjectTitleMode 不应有 .json",
      TisPluginFormTestSupport.formResource(ObjectTitleMode.class.getName()));

    Assert.assertEquals("属性值子类应只持有标题属性字段",
      Set.of("titleProperty"), declaredFormFields(PropertyTitleMode.class));
    Assert.assertEquals("标题属性必须是 SELECTABLE：INPUTTEXT 时级联结果无处落地",
      FormFieldType.SELECTABLE, formFieldOf(PropertyTitleMode.class, "titleProperty").type());
    Assert.assertNotNull("PropertyTitleMode.json 应存在（titleProperty 的文案从这里下发）",
      TisPluginFormTestSupport.formResource(PropertyTitleMode.class.getName()));

    Assert.assertEquals("自定义文本子类应只持有标题文本字段",
      Set.of("customTitle"), declaredFormFields(CustomTitleMode.class));
    Assert.assertNotNull("CustomTitleMode.json 应存在（customTitle 的文案从这里下发）",
      TisPluginFormTestSupport.formResource(CustomTitleMode.class.getName()));

    // 默认子类：Java 初值 + json dftVal 必须逐字等于 displayName（前端按它预选 impl）
    Assert.assertEquals("TimelineLayer.titleMode 的 Java 初值应为默认子类",
      ObjectTitleMode.class, new TimelineLayer().titleMode.getClass());
    Assert.assertEquals("TimelineLayer.json 的 titleMode.dftVal 必须逐字等于默认子类的 displayName",
      TisPluginFormTestSupport.descriptorOf(ObjectTitleMode.class).getDisplayName(),
      formResourceOf(TimelineLayer.class).getJSONObject("titleMode").getString("dftVal"));
  }

  /**
   * {@code PropertyTitleMode.titleProperty} 的候选必须由宿主级联管道以<b>三段路径</b>
   * （{@code titleMode.titleProperty}）回填；本类 descriptor 必须空候选注册
   * （SELECTABLE 未注册会让整张表单打不开）。
   */
  @Test
  public void propertyTitleModeCascadesViaThreeSegmentPath() {
    // 宿主级联 toField：timestampField / titleMode.titleProperty（三段）/ displayProperties[].property
    Descriptor<?> layerDescriptor;
    try {
      layerDescriptor = new TimelineLayer.DescriptorImpl();
    } catch (Throwable t) {
      throw new AssertionError("TimelineLayer.DescriptorImpl 应可无参实例化", t);
    }
    com.qlangtech.tis.extension.ValueChangePipe pipe =
      layerDescriptor.getValueChangePipe(TimelineLayer.KEY_DATA_SOURCE_VAR, false);
    Assert.assertNotNull("TimelineLayer.DescriptorImpl 必须为 dataSourceVar 注册 valueChangePipe", pipe);
    Assert.assertArrayEquals("dataSourceVar 的级联目标应是「时间属性 + 三段标题属性 + 每行展示属性」",
      new String[]{TimelineLayer.KEY_TIMESTAMP_FIELD,
        TimelineLayer.KEY_TITLE_MODE + "." + PropertyTitleMode.KEY_TITLE_PROPERTY,
        TimelineLayer.KEY_DISPLAY_PROPERTIES + "[]." + EventDisplayProperty.KEY_PROPERTY},
      pipe.getToField());

    // 子表单元素 descriptor：SELECTABLE 字段空候选注册（未注册时表单打不开）
    Descriptor<?> descriptor;
    try {
      descriptor = new PropertyTitleMode.DefaultDescriptor();
    } catch (Throwable t) {
      throw new AssertionError("PropertyTitleMode.DefaultDescriptor 应可无参实例化", t);
    }
    try {
      descriptor.getSelectOptions(PropertyTitleMode.KEY_TITLE_PROPERTY);
    } catch (IllegalStateException e) {
      Assert.assertFalse("PropertyTitleMode 未为 titleProperty registerSelectOptions —— 表单会报错："
          + e.getMessage(),
        String.valueOf(e.getMessage()).contains("has not been register"));
    } catch (Throwable ignored) {
      // 已注册，仅选项求值需要 TIS 运行期上下文
    }
  }

  /**
   * {@code timestampField} / {@code displayProperties[].property}
   * 的候选必须随图层 {@code dataSourceVar} 级联（toField 的逐字核对见
   * {@link #propertyTitleModeCascadesViaThreeSegmentPath()}，含三段标题属性路径）。
   */
  @Test
  public void layerPropertyCascadesFromDataSourceVar() {
    Descriptor<?> descriptor;
    try {
      descriptor = new TimelineLayer.DescriptorImpl();
    } catch (Throwable t) {
      throw new AssertionError("TimelineLayer.DescriptorImpl 应可无参实例化（TIS 反射创建 descriptor 的前提）", t);
    }

    // 三个 SELECTABLE 字段都必须注册选项供给：未注册时 DescriptorsJSON.getSelectOptions 抛
    // "has not been register"，整张表单打不开。求值本身需要运行期上下文，故只认「未注册」这条报错。
    // （titleProperty 的注册已移到 PropertyTitleMode.DefaultDescriptor，见
    // propertyTitleModeCascadesViaThreeSegmentPath。）
    for (String field : List.of(TimelineLayer.KEY_DATA_SOURCE_VAR, TimelineLayer.KEY_TIMESTAMP_FIELD,
      TimelineLayer.KEY_SELECTION_VAR)) {
      try {
        descriptor.getSelectOptions(field);
      } catch (IllegalStateException e) {
        Assert.assertFalse("字段 " + field + " 未 registerSelectOptions：" + e.getMessage(),
          String.valueOf(e.getMessage()).contains("has not been register"));
      } catch (Throwable ignored) {
        // 已注册，仅选项求值需要 TIS 运行期上下文
      }
    }

    // timeFormat 的 dftVal 是常量名且与 Java 初值同值
    JSONObject layerJson = formResourceOf(TimelineLayer.class);
    Assert.assertEquals("timeFormat.dftVal 必须是枚举常量名",
      TimelineLayer.EventTimeFormat.DATETIME_MINUTE.name(), layerJson.getJSONObject("timeFormat").getString("dftVal"));
    Assert.assertEquals("timeFormat Java 初值应与 json dftVal 一致",
      TimelineLayer.EventTimeFormat.DATETIME_MINUTE, new TimelineLayer().timeFormat);
  }

  /**
   * {@code timestampField} 必须是时间相关类型（DATE / TIMESTAMP）。
   *
   * <p>判据与文案由 {@code TimelineLayer.timestampFieldTypeViolation} 提供，保存期
   * validateAll 与取数期 fetchLayer 兜底共用同一谓词 —— 三分支都钉住：
   * DATE/TIMESTAMP 合法返回 null；非时间型返回含属性名与实际类型的文案；属性不在
   * 清单里（被删/改名，另一错误域）不越权拦截。
   */
  @Test
  public void timestampFieldMustBeTemporal() {
    com.qlangtech.tis.plugin.ontology.OntologyProperty dateProp =
      Mockito.mock(com.qlangtech.tis.plugin.ontology.OntologyProperty.class);
    Mockito.when(dateProp.getName()).thenReturn("create_time");
    Mockito.when(dateProp.parseOntologyType())
      .thenReturn(com.qlangtech.tis.plugin.ontology.OntologyType.DATE);

    com.qlangtech.tis.plugin.ontology.OntologyProperty intProp =
      Mockito.mock(com.qlangtech.tis.plugin.ontology.OntologyProperty.class);
    Mockito.when(intProp.getName()).thenReturn("event_count");
    Mockito.when(intProp.parseOntologyType())
      .thenReturn(com.qlangtech.tis.plugin.ontology.OntologyType.INTEGER);

    List<com.qlangtech.tis.plugin.ontology.OntologyProperty> colsMeta =
      java.util.Arrays.asList(dateProp, intProp);

    Assert.assertNull("DATE 属性合法", TimelineLayer.timestampFieldTypeViolation("告警", colsMeta, "create_time"));

    String violation = TimelineLayer.timestampFieldTypeViolation("告警", colsMeta, "event_count");
    Assert.assertNotNull("INTEGER 属性必须被拦截", violation);
    Assert.assertTrue("文案应含属性名便于定位：" + violation, violation.contains("event_count"));
    Assert.assertTrue("文案应含实际类型：" + violation, violation.contains("Integer"));

    Assert.assertNull("属性不在清单（被删/改名）不越权拦截",
      TimelineLayer.timestampFieldTypeViolation("告警", colsMeta, "removed_prop"));
    Assert.assertNull("blank timestampField 不校验",
      TimelineLayer.timestampFieldTypeViolation("告警", colsMeta, null));
  }

  /**
   * 时间型候选过滤：{@code WidgetOptionHelper.retainTimeOptions} 只留
   * {@code EndType.DataTypeTime}（DATE/TIMESTAMP）的选项。
   */
  @Test
  public void timeOptionsRetainOnlyTemporal() {
    com.qlangtech.tis.manage.common.OptionWithEndType date =
      new com.qlangtech.tis.manage.common.OptionWithEndType("下单时间", "create_time",
        com.qlangtech.tis.plugin.IEndTypeGetter.EndType.DataTypeTime);
    com.qlangtech.tis.manage.common.OptionWithEndType count =
      new com.qlangtech.tis.manage.common.OptionWithEndType("数量", "event_count",
        com.qlangtech.tis.plugin.IEndTypeGetter.EndType.DataTypeInteger);

    java.util.List<com.qlangtech.tis.manage.common.OptionWithEndType> retained =
      com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper
        .retainTimeOptions(java.util.Arrays.asList(date, count));
    Assert.assertEquals("混入的数值属性必须被过滤掉", 1, retained.size());
    Assert.assertEquals("只应留下时间型选项", "create_time", retained.get(0).getValue());

    Assert.assertTrue("null 入参返回空列表",
      com.qlangtech.tis.plugin.ontology.workshop.widget.impl.WidgetOptionHelper
        .retainTimeOptions(null).isEmpty());
  }

  // ==================================================================
  // EventDisplayProperty
  // ==================================================================

  /**
   * 展示属性行：identity + SELECTABLE + 空候选注册 + MULTI_DESCRIBLE 元素完整契约
   * （viewStyle / clickable 列 / maxHeight，缺任一条子表格静默退化）。
   */
  @Test
  public void eventDisplayPropertyContract() {
    Assert.assertEquals("EventDisplayProperty 应只有 property 一个字段",
      Set.of("property"), declaredFormFields(EventDisplayProperty.class));
    Assert.assertTrue("property 是 identity（列表行身份）",
      formFieldOf(EventDisplayProperty.class, "property").identity());
    Assert.assertEquals("property 必须是 SELECTABLE：INPUTTEXT 时级联结果无处落地",
      FormFieldType.SELECTABLE, formFieldOf(EventDisplayProperty.class, "property").type());
    Assert.assertTrue("property 必填",
      Arrays.asList(formFieldOf(EventDisplayProperty.class, "property").validate())
        .contains(Validator.require));

    Descriptor<?> descriptor;
    try {
      descriptor = new EventDisplayProperty.DefaultDescriptor();
    } catch (Throwable t) {
      throw new AssertionError("EventDisplayProperty.DefaultDescriptor 应可无参实例化", t);
    }
    try {
      descriptor.getSelectOptions(EventDisplayProperty.KEY_PROPERTY);
    } catch (IllegalStateException e) {
      Assert.assertFalse("EventDisplayProperty 未为 property registerSelectOptions —— 表单会报错："
          + e.getMessage(),
        String.valueOf(e.getMessage()).contains("has not been register"));
    } catch (Throwable ignored) {
      // 已注册，仅选项求值需要 TIS 运行期上下文
    }

    assertMultiDescribleElementContract(TimelineLayer.class, TimelineLayer.DescriptorImpl.class);
    assertMultiDescribleElementContract(EventDisplayProperty.class, EventDisplayProperty.DefaultDescriptor.class);
  }

  // ==================================================================
  // EventColor 两态多态
  // ==================================================================

  /**
   * 事件配色：抽象零字段基类 + Default（零字段，按图层顺序取调色板）/
   * Static（color 字段）两子类；宿主字段声明抽象类型、初值 Default、json dftVal 逐字
   * 等于 displayName（前端按 displayName 匹配预选 impl）。
   */
  @Test
  public void eventColorIsPolymorphic() throws Exception {
    assertAbstractParentWithNoFields(AbstractEventColor.class);

    Assert.assertEquals("Default 子类应是零字段（自动配色不需要参数）",
      0, declaredFormFields(DefaultEventColor.class).size());
    Assert.assertNull("零字段的 Default 子类不应有 .json（有 json 意味着有人给它加了字段）",
      TisPluginFormTestSupport.formResource(DefaultEventColor.class.getName()));

    Assert.assertEquals("Static 子类应只持有颜色字段",
      Set.of("color"), declaredFormFields(StaticEventColor.class));
    Assert.assertEquals("颜色字段类型应是 InputColor（FormFieldType.Color 的出入站 processor 依赖它）",
      InputColor.class, fieldType(StaticEventColor.class, "color"));
    Assert.assertEquals("颜色字段必须用 FormFieldType.Color（CLAUDE.md：颜色字段统一走 Color）",
      FormFieldType.Color, formFieldOf(StaticEventColor.class, "color").type());
    Assert.assertNotNull("StaticEventColor.json 应存在（color 的文案从这里下发）",
      TisPluginFormTestSupport.formResource(StaticEventColor.class.getName()));

    // 宿主字段三条：类型抽象 + 初值 Default + require
    Assert.assertEquals("TimelineLayer.eventColor 应声明为抽象基类类型（多态）",
      AbstractEventColor.class, fieldType(TimelineLayer.class, "eventColor"));
    Assert.assertEquals("Java 初值应为 Default 子类",
      DefaultEventColor.class, new TimelineLayer().eventColor.getClass());
    Assert.assertTrue("eventColor 恒非空，应带 Validator.require",
      Arrays.asList(formFieldOf(TimelineLayer.class, "eventColor").validate())
        .contains(Validator.require));

    // dftVal 逐字等于 displayName —— 两边改动必须同步，否则前端 impl 预选失败
    Assert.assertEquals("TimelineLayer.json 的 eventColor.dftVal 必须逐字等于 Default 子类的 displayName",
      TisPluginFormTestSupport.descriptorOf(DefaultEventColor.class).getDisplayName(),
      formResourceOf(TimelineLayer.class).getJSONObject("eventColor").getString("dftVal"));
  }

  // ==================================================================
  // get_data 白名单
  // ==================================================================

  /**
   * {@code layers} / {@code eventOrder} 必须在 {@code get_data} 的白名单里。
   *
   * <p>白名单是唯一决定字段能不能被读到的开关：漏掉 layers，widget.layers 恒为 null
   * 且不报错（响应空 layers，时间线永远空白）；漏掉 eventOrder 则排序永远回落字段初值。
   * 匿名内部类里的局部 List 反射读不到，故用源码文本兜住（先例
   * {@code TestObjectListWidgetMaxObjects#showObjectCountIsInTheGetDataWhitelist}）。
   */
  @Test
  public void layersAndEventOrderAreInGetDataWhitelist() throws IOException {
    String src = readSources();
    Assert.assertTrue("httpProcess 不再读 widget.layers —— 本条断言的前提变了，请复核",
      src.contains("widget.layers"));
    Assert.assertTrue("layers/eventOrder/maxEvents 没进 get_data 白名单 —— 它们恒为 null，"
        + "时间线永远空白且不报错（maxEvents 恒为 null 时 resolveMaxEvents 兜底默认值，"
        + "上限配置静默失效）",
      src.contains("List.of(KEY_LAYERS, KEY_EVENT_ORDER, KEY_MAX_EVENTS"));
    Assert.assertTrue("白名单应带上 FIELD_CONDITIONAL_VISIBILITY（条件可见性闸门要读它）",
      src.contains("FIELD_CONDITIONAL_VISIBILITY"));
    // showLegend 纯前端渲染开关，反而不该进白名单（先例 ChartXYWidget 的 showLegend）
    Assert.assertFalse("showLegend 不应进白名单（纯前端渲染开关，列了也是死键）",
      src.contains("KEY_SHOW_LEGEND") && src.contains("List.of(KEY_LAYERS, KEY_EVENT_ORDER, KEY_SHOW_LEGEND"));
    // 中继条件协议：filtersByLayer 以图层标题为键
    Assert.assertTrue("取数应按 filtersByLayer 施加中继条件",
      src.contains(TimelineWidget.DescriptorImpl.KEY_FILTERS_BY_LAYER));
  }

  // ==================================================================
  // descriptor 可达性（静态断言段：sezpoz 索引）
  // ==================================================================

  /**
   * 所有新 descriptor 都已登记进 sezpoz 索引 —— 漏加 {@code @TISExtension} 是静默失败：
   * 类能编译，但永远不出现在扩展点扫描结果里，表单上是一个空下拉。
   */
  @Test
  public void allDescriptorsAreRegistered() {
    assertIsExtensionDescriptor(TimelineWidget.DescriptorImpl.class, Descriptor.class);
    assertIsExtensionDescriptor(TimelineLayer.DescriptorImpl.class,
      MultiDescribleElementSetSelector.MultiDescribleElementDescriptor.class);
    assertIsExtensionDescriptor(EventDisplayProperty.DefaultDescriptor.class,
      MultiDescribleElementSetSelector.MultiDescribleElementDescriptor.class);
    assertIsExtensionDescriptor(StaticEventColor.DefaultDescriptor.class, AbstractEventColor.BasicDescriptor.class);
    assertIsExtensionDescriptor(DefaultEventColor.DefaultDescriptor.class, AbstractEventColor.BasicDescriptor.class);
    // 标题三态多态（titleMode 是单体嵌套子表单，descriptor 都是 BasicDescriptor ——
    // MultiDescribleElementDescriptor 是 MULTI_DESCRIBLE_PLUGIN 列表元素专用）
    assertIsExtensionDescriptor(ObjectTitleMode.DefaultDescriptor.class, AbstractTitleMode.BasicDescriptor.class);
    assertIsExtensionDescriptor(PropertyTitleMode.DefaultDescriptor.class, AbstractTitleMode.BasicDescriptor.class);
    assertIsExtensionDescriptor(CustomTitleMode.DefaultDescriptor.class, AbstractTitleMode.BasicDescriptor.class);
  }

  // ==================================================================
  // json 资源覆盖
  // ==================================================================

  /**
   * 带字段的类必须有同名 .json（文案下发），零字段类不得有（有 json 意味着加了字段没更新断言）。
   */
  @Test
  public void touchedClassesHaveExpectedFormResources() {
    for (Class<?> clazz : List.of(
      TimelineWidget.class, TimelineLayer.class, EventDisplayProperty.class, StaticEventColor.class,
      PropertyTitleMode.class, CustomTitleMode.class)) {
      String path = "/" + clazz.getName().replace('.', '/') + ".json";
      Assert.assertNotNull("缺少表单资源 " + path + "（表单的 help/placeholder 文案不会下发）",
        clazz.getResourceAsStream(path));
    }
    for (Class<?> clazz : List.of(AbstractEventColor.class, DefaultEventColor.class,
      AbstractTitleMode.class, ObjectTitleMode.class)) {
      String path = "/" + clazz.getName().replace('.', '/') + ".json";
      Assert.assertNull(clazz.getSimpleName() + " 没有任何 @FormField 字段，不应有 "
        + path + "（有 json 意味着有人给它加了字段却没更新本断言）",
        clazz.getResourceAsStream(path));
    }
  }

  // ==================================================================
  // helpers（与 TestChartXYStructure 同款，独立复制避免跨测试类耦合）
  // ==================================================================

  private static final String SEZPOZ_INDEX_PATH =
    "/META-INF/annotations/com.qlangtech.tis.extension.TISExtension.txt";

  private static void assertIsExtensionDescriptor(Class<?> descClazz, Class<?> expectedSuper) {
    Assert.assertTrue(descClazz.getName() + " 的父类应为 " + expectedSuper.getSimpleName(),
      expectedSuper.isAssignableFrom(descClazz.getSuperclass()));
    Assert.assertTrue(descClazz.getName() + " 未出现在 sezpoz 索引中，"
        + "TIS 的 ExtensionFinder 不会发现它（表单上会是一个空下拉）",
      readSezpozIndex().contains(descClazz.getName()));
  }

  private static String readSezpozIndex() {
    try (InputStream in = TestTimelineStructure.class.getResourceAsStream(SEZPOZ_INDEX_PATH)) {
      Assert.assertNotNull("缺少 sezpoz 索引 " + SEZPOZ_INDEX_PATH + "（注解处理器未生效？）", in);
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new AssertionError("读取 sezpoz 索引失败：" + SEZPOZ_INDEX_PATH, e);
    }
  }

  private static void assertMultiDescribleElementContract(Class<?> clazz, Class<?> descriptorClass) {
    Assert.assertTrue(clazz.getSimpleName() + " 的 descriptor 必须 extends MultiDescribleElementDescriptor"
        + "（否则前端拿不到 viewStyle/colsCfg/maxHeight，子表格静默退化）",
      MultiDescribleElementSetSelector.MultiDescribleElementDescriptor.class.isAssignableFrom(descriptorClass));

    MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<?> descriptor;
    try {
      descriptor = (MultiDescribleElementSetSelector.MultiDescribleElementDescriptor<?>)
        descriptorClass.getDeclaredConstructor().newInstance();
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(clazz.getSimpleName() + " 的 descriptor 应可无参实例化", e);
    }
    Assert.assertTrue(clazz.getSimpleName() + " 的 colsConfig 不应为空", !descriptor.colsConfig().isEmpty());
    Assert.assertTrue(clazz.getSimpleName() + " 的 colsConfig 至少要有一列 clickable（否则无法打开编辑面板）",
      descriptor.colsConfig().stream().anyMatch(col -> Boolean.TRUE.equals(col.getClickable())));

    Set<String> formFields = declaredFormFields(clazz);
    for (MultiDescribleElementSetSelector.MultiDescribleElementDescriptor.ColConfig col : descriptor.colsConfig()) {
      Assert.assertTrue(clazz.getSimpleName() + " 的列 " + col + " 不是真实的 @FormField"
          + "（列名写错时表格该列静默为空）", formFields.contains(col.getTitleKey()));
    }
    Assert.assertTrue(clazz.getSimpleName() + " 的 maxHeight 应显式调大（默认仅 100px）",
      descriptor.maxHeight() > 100);
  }

  private static void assertAbstractParentWithNoFields(Class<?> clazz) {
    Assert.assertTrue(clazz.getSimpleName() + " 应是抽象类：两态由具体子类承担",
      Modifier.isAbstract(clazz.getModifiers()));
    Assert.assertTrue(clazz.getSimpleName() + " 应实现 Describable 才能作为 @FormField 字段类型",
      Describable.class.isAssignableFrom(clazz));
    Assert.assertEquals(clazz.getSimpleName() + " 作为抽象父类不得声明 @FormField"
        + "（与子类 ordinal 撞号）", 0, declaredFormFields(clazz).size());
    Assert.assertNull(clazz.getSimpleName() + " 无字段的抽象父类不应有 .json",
      TisPluginFormTestSupport.formResource(clazz.getName()));
  }

  private static String readSources() throws IOException {
    String relative = TimelineWidget.class.getName().replace('.', '/') + ".java";
    // 从 target/classes 往上找到模块根，再拐进 src/main/java
    java.nio.file.Path p = Paths.get("src/main/java", relative);
    Assert.assertTrue("找不到 " + p.toAbsolutePath() + "（surefire 的 cwd 应是模块 basedir）",
      Files.isRegularFile(p));
    return Files.readString(p, StandardCharsets.UTF_8);
  }

  /** 本类自身声明的 {@code @FormField} 字段名（不含继承的） */
  private static Set<String> declaredFormFields(Class<?> clazz) {
    return Arrays.stream(clazz.getDeclaredFields())
      .filter(f -> f.getAnnotation(FormField.class) != null)
      .map(Field::getName)
      .collect(Collectors.toSet());
  }

  private static Class<?> fieldType(Class<?> clazz, String name) {
    try {
      return clazz.getField(name).getType();
    } catch (NoSuchFieldException e) {
      throw new AssertionError(clazz.getSimpleName() + " 上找不到字段 " + name, e);
    }
  }

  /** 读 MULTI_DESCRIBLE_PLUGIN 字段上的 desClazz */
  private static Class<?> desClazzOf(Class<?> clazz, String name) {
    try {
      return clazz.getField(name).getAnnotation(FormField.class).desClazz();
    } catch (NoSuchFieldException e) {
      throw new AssertionError(clazz.getSimpleName() + " 上找不到字段 " + name, e);
    }
  }

  /** 读某类的同名 {@code .json} 表单资源 —— 与 {@code PluginExtraProps.load()} 的定位方式一致 */
  private static JSONObject formResourceOf(Class<?> clazz) {
    String path = "/" + clazz.getName().replace('.', '/') + ".json";
    try (InputStream in = clazz.getResourceAsStream(path)) {
      Assert.assertNotNull("缺少表单资源 " + path, in);
      return JSONObject.parseObject(new String(in.readAllBytes(), StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new AssertionError("读取表单资源失败：" + path, e);
    }
  }

  /** 取指定字段上的 {@code @FormField} 注解，用于断言表单控件类型 */
  private static FormField formFieldOf(Class<?> clazz, String name) {
    try {
      FormField formField = clazz.getField(name).getAnnotation(FormField.class);
      Assert.assertNotNull(clazz.getSimpleName() + "." + name + " 上没有 @FormField", formField);
      return formField;
    } catch (NoSuchFieldException e) {
      throw new AssertionError(clazz.getSimpleName() + " 上找不到字段 " + name, e);
    }
  }
}
