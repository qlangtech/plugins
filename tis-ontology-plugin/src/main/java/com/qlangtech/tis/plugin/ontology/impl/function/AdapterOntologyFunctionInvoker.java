package com.qlangtech.tis.plugin.ontology.impl.function;

import com.qlangtech.tis.plugin.ontology.IOntologyFunctionInvoker;
import com.qlangtech.tis.plugin.ontology.impl.OntologyPluginMeta;
import com.qlangtech.tis.plugin.ontology.workshop.WorkshopModule;

/**
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/13
 */
public abstract class AdapterOntologyFunctionInvoker implements IOntologyFunctionInvoker {

    public WorkshopModule getWorkshop() {
        OntologyPluginMeta meta = OntologyPluginMeta.createPluginMeta();
        return WorkshopModule.load(meta.getDomain(), meta.getWorkshopName());
    }
}
