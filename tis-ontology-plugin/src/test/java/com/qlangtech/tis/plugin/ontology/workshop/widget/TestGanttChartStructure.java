package com.qlangtech.tis.plugin.ontology.workshop.widget;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.impl.XmlFile;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.aggregation.TimeGranularity;
import com.qlangtech.tis.plugin.ontology.workshop.TisPluginFormTestSupport;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.GanttChartWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.AbstractEventColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.AbstractGanttEventType;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.DefaultEventColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.DiscreteEventType;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.GanttLayer;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.HoverProperty;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.StaticEventColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.gantt.TimeRangeEventType;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * {@link GanttChartWidget} 对齐 Palantir Gantt Chart（2026-12 多图层改造）的结构契约。
 * 断言形态照抄 TestTimelineStructure；widget 级字段另有跨仓镜像契约自动守护，
 * 嵌套层（GanttLayer 及其多态子表单）是镜像测试盲区，由本类钉住。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/4
 */
public class TestGanttChartStructure {

  // ------------------------------------------------------------------
  // widget 级字段
  // ------------------------------------------------------------------

  @Test
  public void widgetOwnsOnlyLayerLevelFields() throws Exception {
    // widget 级断言只看本类声明字段（基类 id/title/conditionalVisibility 由镜像契约守护）
    Map<String, FormField> fields = new java.util.LinkedHashMap<>();
    for (Field f : GanttChartWidget.class.getDeclaredFields()) {
      FormField anno = f.getAnnotation(FormField.class);
      if (anno != null) {
        fields.put(f.getName(), anno);
      }
    }
    Assert.assertEquals("widget 顶层应恰有七个表单字段（旧单层四字段不得复活）",
            new TreeSet<>(Arrays.asList("layers", "rowOrdering", "gridUnit",
                    "timelineStartVar", "timelineEndVar", "stacking", "showCurrentTime")),
            new TreeSet<>(fields.keySet()));

    Field layers = GanttChartWidget.class.getField("layers");
    Assert.assertEquals("layers 必须是 MULTI_DESCRIBLE_PLUGIN",
            FormFieldType.MULTI_DESCRIBLE_PLUGIN, layers.getAnnotation(FormField.class).type());
    Assert.assertEquals("layers 的元素类必须是 GanttLayer",
            GanttLayer.class, layers.getAnnotation(FormField.class).desClazz());
    Assert.assertFalse("layers 刻意不挂 require（与 timeline 相反）：存量甘特图 omitField 后"
                    + "图层被清空，挂 require 会堵死存量 widget 的保存",
            Arrays.asList(layers.getAnnotation(FormField.class).validate()).contains(Validator.require));

    Assert.assertEquals("gridUnit 直接复用 core 的 TimeGranularity（pivot rowGranularity 先例）",
            TimeGranularity.class, GanttChartWidget.class.getField("gridUnit").getType());
    Assert.assertNull("gridUnit 可空 = chart.js 时间轴自动，不得有 Java 初值",
            GanttChartWidget.class.getField("gridUnit").get(new GanttChartWidget()));

    for (String varField : new String[]{"timelineStartVar", "timelineEndVar"}) {
      Assert.assertEquals(varField + " 必须是 SELECTABLE（候选来自运行时变量清单）",
              FormFieldType.SELECTABLE, fields.get(varField).type());
      Assert.assertFalse(varField + " 留空 = 时间轴自适应，不挂 require",
              Arrays.asList(fields.get(varField).validate()).contains(Validator.require));
    }

    Assert.assertTrue("showCurrentTime 应是 Boolean 初值 FALSE",
            Boolean.FALSE.equals(GanttChartWidget.class.getField("showCurrentTime").get(new GanttChartWidget())));
    Assert.assertTrue("stacking 初值应为 NEW_ROWS",
            GanttChartWidget.Stacking.NEW_ROWS
                    == GanttChartWidget.class.getField("stacking").get(new GanttChartWidget()));
    Assert.assertTrue("rowOrdering 初值应为 GROUP_ALPHABETICAL",
            GanttChartWidget.RowOrdering.GROUP_ALPHABETICAL
                    == GanttChartWidget.class.getField("rowOrdering").get(new GanttChartWidget()));
  }

  @Test
  public void widgetEnumDefaultsMatchJavaInitialValues() {
    JSONObject resource = TisPluginFormTestSupport.formResource(GanttChartWidget.class.getName());
    Assert.assertEquals("rowOrdering.dftVal 必须逐字等于 Java 初值常量名",
            "GROUP_ALPHABETICAL", resource.getJSONObject("rowOrdering").getString("dftVal"));
    Assert.assertEquals("stacking.dftVal 必须逐字等于 Java 初值常量名",
            "NEW_ROWS", resource.getJSONObject("stacking").getString("dftVal"));
    Assert.assertFalse("showCurrentTime.dftVal 必须是布尔 false（真布尔，非字符串）",
            resource.getJSONObject("showCurrentTime").getBooleanValue("dftVal"));
    Assert.assertNull("gridUnit 可空 = 时间轴自动，不得有 dftVal",
            resource.getJSONObject("gridUnit").get("dftVal"));
  }

  // ------------------------------------------------------------------
  // GanttLayer：数据绑定 + eventType 多态宿主
  // ------------------------------------------------------------------

  @Test
  public void layerCarriesDataBindingAndEventTypePolymorphic() {
    Map<String, FormField> fields = formFieldsOf(GanttLayer.class);
    Assert.assertEquals("图层应恰有八个表单字段",
            new TreeSet<>(Arrays.asList("title", "dataSourceVar", "labelProp", "eventType",
                    "groupByProperty", "eventColor", "hoverProperties", "selectionVar")),
            new TreeSet<>(fields.keySet()));

    Assert.assertTrue("title 是 identity（行定位键 / filtersByLayer 配对键）",
            fields.get("title").identity());
    Assert.assertTrue("title 必填", Arrays.asList(fields.get("title").validate()).contains(Validator.require));

    for (String name : new String[]{"dataSourceVar", "labelProp"}) {
      Assert.assertEquals(name + " 必须是 SELECTABLE", FormFieldType.SELECTABLE, fields.get(name).type());
      Assert.assertTrue(name + " 必填", Arrays.asList(fields.get(name).validate()).contains(Validator.require));
    }

    for (String name : new String[]{"groupByProperty", "selectionVar"}) {
      Assert.assertEquals(name + " 必须是 SELECTABLE", FormFieldType.SELECTABLE, fields.get(name).type());
      Assert.assertFalse(name + " 可选，不挂 require",
              Arrays.asList(fields.get(name).validate()).contains(Validator.require));
    }

    Assert.assertEquals("eventType 的声明类型应为多态抽象基类",
            AbstractGanttEventType.class, fieldOf(GanttLayer.class, "eventType").getType());
    Assert.assertTrue("eventColor 应挂 require（多态字段恒非空）",
            Arrays.asList(fields.get("eventColor").validate()).contains(Validator.require));
    Assert.assertEquals("hoverProperties 的元素类必须是 HoverProperty",
            HoverProperty.class, fields.get("hoverProperties").desClazz());
  }

  // ------------------------------------------------------------------
  // eventType 多态：基类零字段 + 子类各持字段
  // ------------------------------------------------------------------

  @Test
  public void eventTypeIsPolymorphicAndSubclassesOwnTheirFields() {
    Assert.assertTrue("AbstractGanttEventType 应是抽象类",
            java.lang.reflect.Modifier.isAbstract(AbstractGanttEventType.class.getModifiers()));
    Assert.assertEquals("抽象基类不得声明 @FormField（与子类 ordinal 撞号）",
            0, formFieldsOf(AbstractGanttEventType.class).size());
    Assert.assertNull("零字段抽象基类不应有 .json",
            TisPluginFormTestSupport.formResource(AbstractGanttEventType.class.getName()));

    Map<String, FormField> timeRangeFields = formFieldsOf(TimeRangeEventType.class);
    Assert.assertEquals("TimeRange 实现应恰有四个字段（no-end 三态平铺，不搞第三层嵌套）",
            new TreeSet<>(Arrays.asList("startProp", "endProp", "noEndMode", "fallbackEndVar")),
            new TreeSet<>(timeRangeFields.keySet()));
    for (String name : new String[]{"startProp", "endProp"}) {
      Assert.assertTrue(name + " 必填", Arrays.asList(timeRangeFields.get(name).validate()).contains(Validator.require));
    }
    Assert.assertNotNull("TimeRangeEventType.json 应存在", TisPluginFormTestSupport.formResource(TimeRangeEventType.class.getName()));
    Assert.assertEquals("noEndMode.dftVal 必须逐字等于 Java 初值常量名",
            "EXCLUDE", TisPluginFormTestSupport.formResource(TimeRangeEventType.class.getName())
                    .getJSONObject("noEndMode").getString("dftVal"));
    Assert.assertFalse("fallbackEndVar 可选，不挂 require",
            Arrays.asList(timeRangeFields.get("fallbackEndVar").validate()).contains(Validator.require));

    Map<String, FormField> discreteFields = formFieldsOf(DiscreteEventType.class);
    Assert.assertEquals("Discrete 实现应恰有 timestampProp 一个字段",
            new TreeSet<>(List.of("timestampProp")), new TreeSet<>(discreteFields.keySet()));
    Assert.assertTrue("timestampProp 必填",
            Arrays.asList(discreteFields.get("timestampProp").validate()).contains(Validator.require));

    JSONObject layerResource = TisPluginFormTestSupport.formResource(GanttLayer.class.getName());
    Assert.assertEquals("eventType.dftVal 必须逐字等于 TimeRangeEventType 的 displayName",
            "Time Range", layerResource.getJSONObject("eventType").getString("dftVal"));
  }

  // ------------------------------------------------------------------
  // 级联管道：toField 六元素逐字断言
  // ------------------------------------------------------------------

  @Test
  public void layerPropertiesCascadeFromDataSourceVar() {
    GanttLayer.DescriptorImpl descriptor = new GanttLayer.DescriptorImpl();
    com.qlangtech.tis.extension.ValueChangePipe pipe =
            descriptor.getValueChangePipe(GanttLayer.KEY_DATA_SOURCE_VAR, false);
    Assert.assertNotNull("dataSourceVar 必须声明级联管道", pipe);

    Assert.assertArrayEquals("级联目标应为六个（含两段多态路径与 [] 逐行路径），逐字对齐"
                    + "（拼错即前端静默失效）",
            new String[]{
                    GanttLayer.KEY_LABEL_PROP,
                    GanttLayer.KEY_EVENT_TYPE + "." + TimeRangeEventType.KEY_START_PROP,
                    GanttLayer.KEY_EVENT_TYPE + "." + TimeRangeEventType.KEY_END_PROP,
                    GanttLayer.KEY_EVENT_TYPE + "." + DiscreteEventType.KEY_TIMESTAMP_PROP,
                    GanttLayer.KEY_GROUP_BY_PROPERTY,
                    GanttLayer.KEY_HOVER_PROPERTIES + "[]." + HoverProperty.KEY_PROPERTY},
            pipe.getToField());
  }

  @Test
  public void selectableFieldsAreRegistered() {
    GanttLayer.DescriptorImpl descriptor = new GanttLayer.DescriptorImpl();
    for (String field : new String[]{GanttLayer.KEY_DATA_SOURCE_VAR, GanttLayer.KEY_LABEL_PROP,
            GanttLayer.KEY_GROUP_BY_PROPERTY, GanttLayer.KEY_SELECTION_VAR,
            TimeRangeEventType.KEY_START_PROP, TimeRangeEventType.KEY_END_PROP,
            TimeRangeEventType.KEY_FALLBACK_END_VAR, DiscreteEventType.KEY_TIMESTAMP_PROP}) {
      boolean registered;
      try {
        registered = descriptor.getFieldRefConfig(field) != null
                || new TimeRangeEventType.DefaultDescriptor().getFieldRefConfig(field) != null
                || new DiscreteEventType.DefaultDescriptor().getFieldRefConfig(field) != null;
      } catch (IllegalStateException e) {
        registered = false;
      }
      Assert.assertTrue("SELECTABLE 字段 " + field + " 的候选必须已注册（未注册整表单打不开）", registered);
    }
  }

  // ------------------------------------------------------------------
  // 时间属性类型校验谓词三分支
  // ------------------------------------------------------------------

  @Test
  public void temporalPropViolationThreeBranches() {
    com.qlangtech.tis.plugin.ontology.OntologyProperty dateProp =
            new com.qlangtech.tis.plugin.ontology.impl.objtype.DefaultOntologyProperty(
                    "start_at", false, true, "test", com.qlangtech.tis.plugin.ontology.OntologyType.TIMESTAMP);
    com.qlangtech.tis.plugin.ontology.OntologyProperty intProp =
            new com.qlangtech.tis.plugin.ontology.impl.objtype.DefaultOntologyProperty(
                    "amount", false, true, "test", com.qlangtech.tis.plugin.ontology.OntologyType.INTEGER);

    List<com.qlangtech.tis.plugin.ontology.OntologyProperty> cols = List.of(dateProp, intProp);

    Assert.assertNull("时间型属性合法返回 null",
            GanttLayer.temporalPropViolation("L", cols, "start_at", "时间"));
    String violation = GanttLayer.temporalPropViolation("L", cols, "amount", "时间");
    Assert.assertNotNull("非时间型必须拦截", violation);
    Assert.assertTrue("文案须含属性名", violation.contains("amount"));
    Assert.assertNull("属性不在清单时不越权拦截",
            GanttLayer.temporalPropViolation("L", cols, "removed_prop", "时间"));
  }

  // ------------------------------------------------------------------
  // hoverProperties 元素契约
  // ------------------------------------------------------------------

  @Test
  public void hoverPropertyContract() {
    Map<String, FormField> fields = formFieldsOf(HoverProperty.class);
    Assert.assertEquals("HoverProperty 应恰有 property 一个字段",
            Set.of("property"), fields.keySet());
    Assert.assertTrue("property 是 identity", fields.get("property").identity());
    Assert.assertEquals(FormFieldType.SELECTABLE, fields.get("property").type());
    Assert.assertTrue(Arrays.asList(fields.get("property").validate()).contains(Validator.require));
  }

  // ------------------------------------------------------------------
  // 两态颜色三件套
  // ------------------------------------------------------------------

  @Test
  public void eventColorIsPolymorphic() {
    Assert.assertTrue("AbstractEventColor 应是抽象类",
            java.lang.reflect.Modifier.isAbstract(AbstractEventColor.class.getModifiers()));
    Assert.assertEquals("抽象基类不得声明 @FormField", 0, formFieldsOf(AbstractEventColor.class).size());
    Assert.assertNull("零字段 Default 实现不应有 .json",
            TisPluginFormTestSupport.formResource(DefaultEventColor.class.getName()));
    Assert.assertNotNull("Static 实现声明了 @FormField，必须有 json",
            TisPluginFormTestSupport.formResource(StaticEventColor.class.getName()));
    Assert.assertTrue("GanttLayer.eventColor 初值应为 Default",
            new GanttLayer().eventColor instanceof DefaultEventColor);

    JSONObject layerResource = TisPluginFormTestSupport.formResource(GanttLayer.class.getName());
    Assert.assertEquals("eventColor.dftVal 必须逐字等于 DefaultEventColor 的 displayName",
            "Default", layerResource.getJSONObject("eventColor").getString("dftVal"));
  }

  // ------------------------------------------------------------------
  // get_data 白名单与 filtersByLayer（源文本法，照抄 TestTimelineStructure）
  // ------------------------------------------------------------------

  @Test
  public void layersAreInGetDataWhitelistAndPureFrontendFieldsAreNot() throws Exception {
    String source = readSource(GanttChartWidget.class);
    Assert.assertTrue("get_data 白名单必须含 layers 与 conditionalVisibility"
                    + "（漏 layers 则 widget.layers 恒 null 且不报错）",
            source.contains("List.of(KEY_LAYERS, FIELD_CONDITIONAL_VISIBILITY"));
    Assert.assertTrue("filtersByLayer 中继协议必须存在", source.contains("KEY_FILTERS_BY_LAYER"));
    Assert.assertFalse("rowOrdering 是纯前端渲染项，不该进白名单", source.contains("KEY_ROW_ORDERING, FIELD"));
    Assert.assertFalse("stacking 是纯前端渲染项，不该进白名单", source.contains("KEY_STACKING, FIELD"));
  }

  // ------------------------------------------------------------------
  // sezpoz 索引：全部 descriptor 已注册
  // ------------------------------------------------------------------

  @Test
  public void allDescriptorsAreRegistered() throws Exception {
    for (Class<?> clazz : List.of(GanttChartWidget.DescriptorImpl.class,
            GanttLayer.DescriptorImpl.class, HoverProperty.DefaultDescriptor.class,
            TimeRangeEventType.DefaultDescriptor.class, DiscreteEventType.DefaultDescriptor.class,
            DefaultEventColor.DefaultDescriptor.class, StaticEventColor.DefaultDescriptor.class)) {
      Assert.assertTrue(clazz.getName() + " 缺少 @TISExtension sezpoz 索引（descriptor 不会生效）",
              readSezpozIndex(clazz));
    }
  }

  // ------------------------------------------------------------------
  // json 资源有/无矩阵
  // ------------------------------------------------------------------

  @Test
  public void touchedClassesHaveExpectedFormResources() {
    for (Class<?> clazz : List.of(GanttChartWidget.class, GanttLayer.class,
            TimeRangeEventType.class, DiscreteEventType.class, HoverProperty.class,
            StaticEventColor.class)) {
      Assert.assertNotNull(clazz.getSimpleName() + " 声明了 @FormField，必须有 json 资源",
              TisPluginFormTestSupport.formResource(clazz.getName()));
    }
    for (Class<?> clazz : List.of(AbstractGanttEventType.class, AbstractEventColor.class,
            DefaultEventColor.class)) {
      Assert.assertNull(clazz.getSimpleName() + " 无 @FormField（或零字段缺省实现），不应有 json",
              TisPluginFormTestSupport.formResource(clazz.getName()));
    }
  }

  // ------------------------------------------------------------------
  // 存量兼容：4 条 omitField（源文本法）
  // ------------------------------------------------------------------

  @Test
  public void legacyFieldsAreOmitted() throws Exception {
    String source = readSource(com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore.class);
    for (String legacy : new String[]{"objectSetVar", "labelProp", "startProp", "endProp"}) {
      Assert.assertTrue("GanttChartWidget 的旧字段 " + legacy + " 必须 omitField"
                      + "（否则存量 XML UnknownFieldException，整个 module 加载失败）",
              source.contains("omitField(GanttChartWidget.class, \"" + legacy + "\")"));
    }
  }

  // ------------------------------------------------------------------
  // helpers（照抄 TestTimelineStructure 简化版）
  // ------------------------------------------------------------------

  private static Map<String, FormField> formFieldsOf(Class<?> clazz) {
    Map<String, FormField> map = new java.util.LinkedHashMap<>();
    for (Class<?> c = clazz; c != null && c != Object.class; c = c.getSuperclass()) {
      for (Field f : c.getDeclaredFields()) {
        FormField anno = f.getAnnotation(FormField.class);
        if (anno != null) {
          map.put(f.getName(), anno);
        }
      }
    }
    return map;
  }

  private static Field fieldOf(Class<?> clazz, String name) {
    try {
      return clazz.getField(name);
    } catch (NoSuchFieldException e) {
      throw new AssertionError(e);
    }
  }

  private static String readSource(Class<?> clazz) throws Exception {
    // target/classes 里只有 .class；源码相对模块根目录定位
    Path root = Path.of(System.getProperty("user.dir"));
    String rel = clazz.getName().replace('.', '/') + ".java";
    Path src = root.resolve("src/main/java").resolve(rel);
    if (!Files.exists(src)) {
      src = root.resolve("src/test/java").resolve(rel);
    }
    Assert.assertTrue("源文件不存在：" + src, Files.exists(src));
    return Files.readString(src, StandardCharsets.UTF_8);
  }

  private static boolean readSezpozIndex(Class<?> descriptorClass) throws Exception {
    // sezpoz 索引挂在宿主类（@TISExtension 标注类的声明类）资源上
    Class<?> host = descriptorClass.getDeclaringClass() != null
            ? descriptorClass.getDeclaringClass() : descriptorClass;
    String path = "/META-INF/annotations/com.qlangtech.tis.extension.TISExtension";
    try (var in = host.getResourceAsStream(path)) {
      if (in == null) {
        return false;
      }
      String content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
      return content.contains(descriptorClass.getName());
    }
  }
}
