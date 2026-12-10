package com.qlangtech.tis.plugin.ontology.impl.infer;

import com.alibaba.citrus.turbine.Context;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.google.common.collect.Lists;
import com.qlangtech.tis.extension.IPropertyType;
import com.qlangtech.tis.extension.OneStepOfMultiSteps;
import com.qlangtech.tis.manage.common.Option;
import com.qlangtech.tis.plugin.IEndTypeGetter;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;
import com.qlangtech.tis.plugin.ds.CMeta;
import com.qlangtech.tis.plugin.ds.ElementCreatorFactory;
import com.qlangtech.tis.plugin.ds.ViewContent;
import com.qlangtech.tis.plugin.ontology.Ontology;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.impl.glossary.DefaultOntologyGlossary;
import com.qlangtech.tis.plugin.ontology.impl.infer.InferenceParse.ValidationVerdict;
import com.qlangtech.tis.plugin.ontology.impl.infer.validation.LinkerDataValidator;
import com.qlangtech.tis.plugin.ontology.impl.infer.validation.MeaningJudge;
import com.qlangtech.tis.plugin.ontology.impl.infer.validation.ValidationConfig;
import com.qlangtech.tis.runtime.module.misc.IControlMsgHandler;
import com.qlangtech.tis.util.DescriptorsJSON;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.ws.rs.NotSupportedException;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;

import static com.qlangtech.tis.plugin.ontology.OntologyDomain.NAME_ONTOLOGY_DOMAIN;
import static com.qlangtech.tis.plugin.ontology.impl.infer.InferenceParse.KEY_SELECTED;

/**
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/6/8
 */
public abstract class BaseInferenceParseCreatorFactory implements ElementCreatorFactory<InferenceParse> {

    private static final Logger logger = LoggerFactory.getLogger(BaseInferenceParseCreatorFactory.class);

    @Override
    public final CMeta.ParsePostMCols<InferenceParse> parsePostMCols(IPropertyType propertyType
            , IControlMsgHandler msgHandler, Context context, String keyColsMeta, JSONArray targetCols) {
        CMeta.ParsePostMCols<InferenceParse> mCols = new CMeta.ParsePostMCols<>();
        for (Object c : targetCols) {
            if (c instanceof JSONObject col) {
                Integer id = col.getInteger("id");
                Boolean selected = col.getBoolean(KEY_SELECTED);

               // Ontology.OntologyEnum ontologyEnum = null;
                IEndTypeGetter.EndType endType = IEndTypeGetter.EndType.parse(col.getString(Option.KEY_END_TYPE));
//                Ontology ontologyRes = switch (ontologyEnum) {
//                    case ValueType -> new DefaultOntologyValueType();
//                    case Linker -> new DefaultOntologyLinker();
//                    case Glossary -> new DefaultOntologyGlossary();
//                    case SharedProperty -> new DefaultOntologySharedProperty();
//                    default -> throw new IllegalStateException("Illegal ontologyEnum:" + ontologyEnum);
//                };

//                Integer id, DeserializeOntologyRes.InferBatch inferBatch, String reason //
//                        , InferenceParse.InferenceConfidence
//                confidence, String name, Ontology.OntologyEnum ontologyEnum, List< UDFDesc > ontologyLiteriaInfo

                InferenceParse infer = new InferenceParse(id, this.getInferBatch(), col.getString(InferenceParse.KEY_REASON)
                        , InferenceParse.InferenceConfidence.parse(col.getString(InferenceParse.KEY_CONFIDENCE))
                        , col.getString(InferenceParse.KEY_NAME), endType, null, Collections.emptyList());

//                InferenceParse.deserialize(id, this.getInferBatch(), col, ontologyRes);
//
//                InferenceParse<?> infer = new InferenceParse(id, DeserializeOntologyRes.InferBatch.LinkTypeBatch
//                        , StringUtils.EMPTY, InferenceParse.InferenceConfidence.Low, new DefaultOntologyGlossary());
//
//                InferenceParse defaultInterence = createDefaultInterence(id);
                // JSON 中没有该字段，视为"默认选中"，返回 true
                infer.setSelected(selected == null || selected);
                // 数据校验判定回填（增量字段，键缺省 = null，老前端提交不带这些键也能通过）
                ValidationVerdict verdict = ValidationVerdict.parse(col.getString(InferenceParse.KEY_VERDICT));
                if (verdict != null) {
                    infer.setValidationResult(verdict //
                            , col.getDouble(InferenceParse.KEY_CONTAINMENT_RATIO) //
                            , col.getBoolean(InferenceParse.KEY_JOIN_ROW_FOUND) //
                            , col.getString(InferenceParse.KEY_VERDICT_REASON));
                }
                mCols.writerCols.add(infer);
            } else {
                throw new IllegalStateException("type of c:" + c.getClass().getName() + " must be " + JSONObject.class.getName());
            }
        }
        return mCols;
    }

    protected abstract DeserializeOntologyRes.InferBatch getInferBatch();

    @Override
    public final String getTuplesKey() {
        return "_inferResults";
    }

    @Override
    public final void appendExternalJsonProp(IPropertyType propertyType, JSONObject biz) {
        //ElementCreatorFactory.super.appendExternalJsonProp(propertyType, biz);
        OntologyPluginMeta pluginMeta = OntologyPluginMeta.createPluginMeta();
        DeserializeOntologyRes inferOntologyRes = DeserializeOntologyRes.getDomainInferResult(pluginMeta.getDomain());
        // Linker 候选数据验证（issue tis#519）：Step5 review 表单打开时惰性执行，verdict 随
        // inferenceResult 一并下发。只对支持 Linker 的工厂生效（Step3 共享属性/值类型/术语表单
        // 加载不触发 JDBC 探针）；整体 try/catch —— 校验环节的任何故障都不阻塞表单加载。
        if (getSupportOntologyEnum().contains(Ontology.OntologyEnum.Linker)) {
            try {
                ValidationConfig validationConfig = inferOntologyRes.getValidationConfig();
                if (validationConfig.enableDataValidation()) {
                    List<InferenceParse> linkerItems = inferOntologyRes.getTargetInferenceParseResult( //
                            getSupportOntologyEnum());
                    new LinkerDataValidator(pluginMeta.getDomain(), validationConfig //
                            , MeaningJudge.forLlmProvider(inferOntologyRes.getLlmProvider())) //
                            .validateAll(linkerItems, inferOntologyRes::getLinkerFor);
                }
            } catch (Exception e) {
                logger.warn("appendExternalJsonProp: linker data validation failed — skip silently", e);
            }
        }
        List<InferenceParse> inferenceResult = inferOntologyRes.getTargetInferenceParseResult( //
                getSupportOntologyEnum());

        biz.put("inferenceResult", Lists.reverse(inferenceResult));
        biz.put(DescriptorsJSON.KEY_IMPL, getInferOntologyFromLLMExecuteClass().getName());
        biz.put(NAME_ONTOLOGY_DOMAIN, pluginMeta.getDomain());
    }

    protected abstract Set<Ontology.OntologyEnum> getSupportOntologyEnum();

    protected abstract Class<? extends OneStepOfMultiSteps> getInferOntologyFromLLMExecuteClass();

    @Override
    public final ViewContent getViewContentType() {
        return ViewContent.OntologyResInference;
    }

    @Override
    public InferenceParse createDefault(JSONObject targetCol) {
        return createDefaultInterence(0);
    }

    private static InferenceParse createDefaultInterence(Integer id) {
        return new InferenceParse(id, DeserializeOntologyRes.InferBatch.LinkTypeBatch
                , StringUtils.EMPTY, InferenceParse.InferenceConfidence.Low, new DefaultOntologyGlossary() {
            @Override
            public List<UDFDesc> getLiteria() {
                return Collections.emptyList();
            }

            @Override
            public OntologyEnum ontologyType() {
                return OntologyEnum.Glossary;
            }
        });
    }

    @Override
    public InferenceParse create(JSONObject targetCol, BiConsumer<String, String> errorProcess) {
        throw new NotSupportedException();
    }
}
