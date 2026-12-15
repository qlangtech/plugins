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
package com.qlangtech.tis.plugin.datax.transformer.impl.valtransform;

import com.qlangtech.tis.extension.Describable;
import com.qlangtech.tis.plugin.datax.transformer.PluginLiteriaDesc;
import com.qlangtech.tis.plugin.datax.transformer.UDFDesc;

import java.io.Serializable;
import java.util.List;

/**
 * 拷贝 UDF（如 {@code CopyValUDF}）执行「from 列 → to 列」拷贝过程中的值转化插件抽象定义。
 * <p>
 * 宿主 UDF 上该字段恒非空：默认 none（{@link NoneValTransform}，无改动原值拷贝）；
 * 设置了具体实现（如 DateTime 格式化）则在拷贝过程中先对值做转化再写入 to 列。
 * <p>
 * 候选集机制：子类以 {@code @TISExtension} Descriptor 声明，框架按
 * {@code AbstractValTransform.isAssignableFrom(descriptor.getT())} 自动纳入下拉候选，
 * 基类零 @FormField 字段因此无需基类 json 资源。
 * <p>
 * 本类与其实现同住 tis-transformer 模块（对齐 {@code AbstractFromColumnUDFDefinition} /
 * {@code TargetRowsCache} 先例）：唯一消费方在本模块，放核心层反而引入
 * 「tpi 须搭配特定 core 版本发布」的部署耦合；XStream 落盘持久化的是具体实现类 FQCN，
 * 基类搬移对存量数据零影响。
 * <p>
 * 序列化注意：UDF 实例会随 Flink job graph 一起被 Java 序列化
 * （ReocrdTransformerMapper 直接持有 List&lt;UDFDefinition&gt;），实现类必须保持 Serializable，
 * 不可序列化的运行期对象（如 DateTimeFormatter）须用 transient + 懒初始化。
 *
 * @author: 百岁（baisui@qlangtech.com）
 * @create: 2026-12-14
 **/
public abstract class AbstractValTransform implements Describable<AbstractValTransform>, Serializable,
        PluginLiteriaDesc {

    /**
     * 是否空操作语义（不实际转化值）：宿主 UDF 的 evaluate 据此走原值拷贝路径，
     * 避免宿主依赖具体实现类。无转化实现（如 none）覆写返回 true。
     */
    public boolean isNoop() {
        return false;
    }

    /**
     * {@link com.qlangtech.tis.plugin.datax.transformer.PluginImpl#getImpl() PluginImpl.getImpl()} 标准实现：
     * 返回运行时实现类全名（与 UDFDefinition 同口径）
     */
    @Override
    public final String getImpl() {
        return this.getClass().getName();
    }

    /**
     * 将 from 列的原始值转化为字符串值（宿主 UDF 会经 record.setString 写入 to 列）。
     * <p>
     * 注意 from 列的运行期取值在不同执行链路上形态不同：
     * batch DataX 路径是 {@code com.alibaba.datax.common.element.Column}，
     * Flink 增量链路（ReocrdTransformerMapper）是行内裸值（LocalDateTime 等），
     * 实现不得把值强转成 Column。值不具备本转化支持的语义时抛 {@link IllegalStateException}，
     * 由同步任务失败把错误暴露出来（配置期未做列类型校验，运行期是唯一防线）。
     *
     * @param fromVal from 列原始值，调用方保证非 null
     * @return 转化后的字符串值
     */
    public abstract String transformToString(Object fromVal);

    /**
     * 本转化的描述信息，由宿主 UDF 的 {@code getLiteria()} 以
     * {@code UDFDesc(KEY_VAL_TRANSFORM, ...)} 形式嵌套拼接；空操作实现返回空列表
     */
    @Override
    public abstract List<UDFDesc> getLiteria();
}
