package com.qlangtech.tis.plugin.ontology.workshop.widget;

import com.alibaba.fastjson.JSONObject;
import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.extension.Descriptor;
import com.qlangtech.tis.extension.impl.XmlFile;
import com.qlangtech.tis.plugin.IPluginStore;
import com.qlangtech.tis.plugin.MultiDescribleElementSetSelector;
import com.qlangtech.tis.plugin.annotation.FormField;
import com.qlangtech.tis.plugin.annotation.FormFieldType;
import com.qlangtech.tis.plugin.annotation.Validator;
import com.qlangtech.tis.plugin.ontology.workshop.TisPluginFormTestSupport;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ExternalInputConfig;
import com.qlangtech.tis.plugin.ontology.workshop.model.definition.ObjectSetDefinitionConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ChartPieWidget;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie.AbstractSegmentColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie.DefaultSegmentColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie.PieSegmentConfig;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartpie.StaticSegmentColor;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.AbstractSeriesAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.CountAggregation;
import com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.LegendConfig;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * {@link ChartPieWidget} 对齐 Palantir Pie Chart（2026-12）的结构契约：
 * 聚合多态复用 chartxy 六实现、图例多态、选中写回、扇区覆盖 type-13、
 * 管道 toField 字符串逐字对齐。
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/3
 */
public class TestChartPieStructure {

  // ------------------------------------------------------------------
  // 聚合多态：复用 chartxy 六实现（不新建子类）
  // ------------------------------------------------------------------

  @Test
  public void aggregationIsPolymorphicReusingChartxyImpls() throws Exception {
    Field field = ChartPieWidget.class.getField("aggregation");
    Assert.assertEquals("aggregation 的声明类型应为 chartxy 抽象基类（六实现零拷贝复用）",
            AbstractSeriesAggregation.class, field.getType());
    Assert.assertTrue("Java 初值应为 Count（计数无需属性，是聚合的缺省形态）",
            field.get(new ChartPieWidget()) instanceof CountAggregation);
    Assert.assertTrue("宿主字段应带 Validator.require",
            Arrays.asList(field.getAnnotation(FormField.class).validate()).contains(Validator.require));

    // 管道 toField 逐字钉住：拼错即静默失效（前端解析点不校验该字符串）
    Assert.assertEquals("两段非列表管道路径必须逐字等于「宿主字段名.聚合属性字段名」",
            "aggregation." + AbstractSeriesAggregation.KEY_PROPERTY,
            ChartPieWidget.DescriptorImpl.TO_FIELD_AGGREGATION_PROPERTY);

    JSONObject resource = TisPluginFormTestSupport.formResource(ChartPieWidget.class.getName());
    Assert.assertEquals("aggregation 的 dftVal 必须逐字等于 CountAggregation 的 displayName",
            "Count", resource.getJSONObject("aggregation").getString("dftVal"));
  }

  // ------------------------------------------------------------------
  // 图例多态：复用 chartxy 体系
  // ------------------------------------------------------------------

  @Test
  public void legendIsPolymorphicReusingChartxyImpls() throws Exception {
    Field field = ChartPieWidget.class.getField("showLegend");
    Assert.assertEquals("showLegend 的声明类型应为 chartxy 抽象基类",
            com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.AbstractLegendConfig.class,
            field.getType());
    Assert.assertTrue("Java 初值应为启用实现",
            field.get(new ChartPieWidget())
                    instanceof com.qlangtech.tis.plugin.ontology.workshop.widget.impl.chartxy.LegendConfig);

    JSONObject resource = TisPluginFormTestSupport.formResource(ChartPieWidget.class.getName());
    Assert.assertEquals("showLegend 的 dftVal 必须逐字等于 LegendConfig 的 displayName",
            "Legend", resource.getJSONObject("showLegend").getString("dftVal"));
  }

  // ------------------------------------------------------------------
  // 选中写回：SELECTABLE + 不挂 require + 候选已注册
  // ------------------------------------------------------------------

  @Test
  public void selectionAsFilterVarBindsObjectSetFilterVariable() throws Exception {
    Field field = ChartPieWidget.class.getField("selectionAsFilterVar");
    Assert.assertEquals(String.class, field.getType());
    Assert.assertEquals("必须是 SELECTABLE（候选来自运行时变量清单）",
            FormFieldType.SELECTABLE, field.getAnnotation(FormField.class).type());
    Assert.assertFalse("留空 = 不启用写回，不得挂 require",
            Arrays.asList(field.getAnnotation(FormField.class).validate()).contains(Validator.require));

    // 候选注册守卫：SELECTABLE 未注册会让整张表单打不开
    ChartPieWidget.DescriptorImpl descriptor = new ChartPieWidget.DescriptorImpl();
    Assert.assertNotNull("selectionAsFilterVar 的候选必须已注册",
            descriptor.getFieldRefConfig(ChartPieWidget.KEY_SELECTION_AS_FILTER_VAR));
  }

  // ------------------------------------------------------------------
  // segments：type-13 元素契约
  // ------------------------------------------------------------------

  @Test
  public void segmentsIsMultiDescribleWithContractedElement() throws Exception {
    Field field = ChartPieWidget.class.getField("segments");
    FormField anno = field.getAnnotation(FormField.class);
    Assert.assertEquals("segments 必须是 MULTI_DESCRIBLE_PLUGIN",
            FormFieldType.MULTI_DESCRIBLE_PLUGIN, anno.type());
    Assert.assertEquals(PieSegmentConfig.class, anno.desClazz());
    Assert.assertTrue("元素类必须实现 IPluginStore.MultiDescribleElement"
                    + "（identityValue 无处取则 type-13 线格式无法定位行）",
            IPluginStore.MultiDescribleElement.class.isAssignableFrom(PieSegmentConfig.class));

    // identity 字段恰好一个，且是 label
    long identityCount = Arrays.stream(PieSegmentConfig.class.getDeclaredFields())
            .filter(f -> f.getAnnotation(FormField.class) != null)
            .filter(f -> f.getAnnotation(FormField.class).identity())
            .count();
    Assert.assertEquals("元素类必须有且只有一个 identity 字段", 1, identityCount);
    Assert.assertEquals("identity 应是 label（扇区标签值，Palantir Segment value 同款）",
            PieSegmentConfig.KEY_LABEL,
            Arrays.stream(PieSegmentConfig.class.getDeclaredFields())
                    .filter(f -> f.getAnnotation(FormField.class) != null
                            && f.getAnnotation(FormField.class).identity())
                    .findFirst().orElseThrow().getName());

    // 元素 descriptor：Table 视图 + 至少一列 clickable
    PieSegmentConfig.DefaultDescriptor elementDesc = new PieSegmentConfig.DefaultDescriptor();
    Assert.assertEquals("Table 视图（表格展现，扇区覆盖行少而宽）",
            "Table", String.valueOf(elementDesc.viewStyle()));
    long clickable = elementDesc.colsConfig().stream()
            .filter(c -> String.valueOf(c).contains("clickable") || isClickable(c))
            .count();
    Assert.assertTrue("Table 视图至少一列 clickable（框架硬要求）", clickable >= 1);
  }

  /** ColConfig 的 clickable 判定：反射读 flag 字段（类型可能是 Boolean/int） */
  private boolean isClickable(Object colConfig) {
    for (Class<?> c = colConfig.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
      try {
        java.lang.reflect.Field f = c.getDeclaredField("clickable");
        f.setAccessible(true);
        Object v = f.get(colConfig);
        return v instanceof Boolean b ? b : v instanceof Number n && n.intValue() != 0;
      } catch (NoSuchFieldException e) {
        // 沿父类链继续找
      } catch (IllegalAccessException e) {
        return false;
      }
    }
    return false;
  }

  // ------------------------------------------------------------------
  // 两态颜色：Abstract / Default / Static
  // ------------------------------------------------------------------

  @Test
  public void segmentColorIsTwoStatePolymorphic() {
    Assert.assertTrue("AbstractSegmentColor 应是抽象类",
            Modifier.isAbstract(AbstractSegmentColor.class.getModifiers()));
    Assert.assertEquals("抽象基类不得声明 @FormField（与子类 ordinal 撞号）",
            0, formFieldsOf(AbstractSegmentColor.class).size());
    Assert.assertEquals("Default 实现应是零字段",
            0, formFieldsOf(DefaultSegmentColor.class).size());
    Assert.assertNull("零字段的 Default 实现不应有 .json",
            TisPluginFormTestSupport.formResource(DefaultSegmentColor.class.getName()));
    Assert.assertNotNull("Static 实现声明了 @FormField，必须有 json",
            TisPluginFormTestSupport.formResource(StaticSegmentColor.class.getName()));

    Assert.assertTrue("PieSegmentConfig.color 初值应为 Default",
            new PieSegmentConfig().color instanceof DefaultSegmentColor);
    Assert.assertTrue("宿主字段类型应为抽象父类",
            AbstractSegmentColor.class.isAssignableFrom(
                    formFieldsOf(PieSegmentConfig.class).keySet().stream()
                            .map(k -> fieldOf(PieSegmentConfig.class, k)).filter(f -> f.getName().equals("color"))
                            .findFirst().orElseThrow().getType()));
  }

  // ------------------------------------------------------------------
  // 存量兼容：valueProperty omitField
  // ------------------------------------------------------------------

  @Test
  public void legacyValuePropertyOmitted() throws Exception {
    // 触发 WorkshopWidgetStore 的 static 注册（omitField / converter）
    Class.forName(com.qlangtech.tis.plugin.ontology.workshop.store.WorkshopWidgetStore.class.getName());
    String xml = "<com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ChartPieWidget>"
            + "<dataSourceVar>v</dataSourceVar>"
            + "<labelProperty>region</labelProperty>"
            + "<valueProperty>amount</valueProperty>"
            + "</com.qlangtech.tis.plugin.ontology.workshop.widget.impl.ChartPieWidget>";
    ChartPieWidget widget = (ChartPieWidget) XmlFile.DEFAULT_XSTREAM.fromXML(xml);
    Assert.assertEquals("region", widget.labelProperty);
    Assert.assertNotNull("旧 valueProperty 元素被 omit 后整行仍可读入；多态字段由 readResolve 兜底",
            widget.aggregation);
  }

  // ------------------------------------------------------------------
  // helpers
  // ------------------------------------------------------------------

  private static List<String> formFieldNames(Class<?> clazz) {
    List<String> names = new ArrayList<>();
    for (Class<?> c = clazz; c != null && c != Object.class; c = c.getSuperclass()) {
      for (Field f : c.getDeclaredFields()) {
        if (f.getAnnotation(FormField.class) != null) {
          names.add(f.getName());
        }
      }
    }
    return names;
  }

  private static java.util.Map<String, FormField> formFieldsOf(Class<?> clazz) {
    java.util.Map<String, FormField> map = new java.util.LinkedHashMap<>();
    for (Class<?> c = clazz; c != null && c != Object.class; c = c.getSuperclass()) {
      for (Field f : c.getDeclaredFields()) {
        if (f.getAnnotation(FormField.class) != null) {
          map.put(f.getName(), f.getAnnotation(FormField.class));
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
}
