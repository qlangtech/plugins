# ComponentSchemaRegistry schema 抽查样例

记录 step-07 实测的 TISJsonSchema.root() 真实结构（生成轮 chatJson 的原料），
后续步骤（step-10 PromptBuilder / step-13 PluginInstanceBuilder）以此为准。

## root() 结构（OpenAI structured output 严格模式包装）

```json
{
  "schema": {
    "additionalProperties": false,
    "type": "object",
    "properties": {
      "impl": { "const": "<impl FQCN>", "description": "concrete plugin implement class", "type": "string" },
      "vals": {
        "additionalProperties": false,
        "type": "object",
        "properties": {
          "<@FormField 字段名>": { "type": "...", "description": "<help+dftVal+候选说明>" }
        }
      }
    }
  },
  "name": "<displayName>",
  "strict": true
}
```

## 实测要点（2026-11-30）

- ObjectTableWidget：vals.properties 含 objectSetVar / activeObjectVar / selectedObjectsVar /
  columns；SELECTABLE 绑定字段的 description 内联了变量候选说明
  （"实例可选类型如下: 1. OBJECT_SET:hetero=workshop_variable,impl=...ObjectSetVariable"）
- ObjectSetVariable：vals.properties 含 definitionConfig（嵌套多态）
- 单测环境构建 SELECTABLE 字段 schema 需铺线程上下文：
  PartialSettedPluginContext + DefaultContext + UploadPluginMeta.parse
  （"widget:require,ontology_domain_x,workshop_x"，取值随意但不能为空）
