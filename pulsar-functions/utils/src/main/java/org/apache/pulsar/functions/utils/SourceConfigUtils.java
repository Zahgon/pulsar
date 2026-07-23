/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.functions.utils;

import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.pulsar.functions.utils.FunctionCommon.convertProcessingGuarantee;
import static org.apache.pulsar.functions.utils.FunctionCommon.getSourceType;
import static org.apache.pulsar.functions.utils.FunctionConfigUtils.convertProducerConfigToProducerSpec;
import static org.apache.pulsar.functions.utils.FunctionConfigUtils.convertProducerSpecToProducerConfig;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import java.io.IOException;
import java.lang.reflect.Type;
import java.util.HashMap;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import net.bytebuddy.description.type.TypeDefinition;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.pool.TypePool;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.functions.Resources;
import org.apache.pulsar.common.io.BatchSourceConfig;
import org.apache.pulsar.common.io.ConnectorDefinition;
import org.apache.pulsar.common.io.SourceConfig;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.config.validation.ConfigValidation;
import org.apache.pulsar.functions.api.utils.IdentityFunction;
import org.apache.pulsar.functions.proto.Function;
import org.apache.pulsar.functions.proto.Function.FunctionDetails;
import org.apache.pulsar.io.core.BatchSource;
import org.apache.pulsar.io.core.Source;

@Slf4j
public class SourceConfigUtils {

    @Getter
    @Setter
    @AllArgsConstructor
    public static class ExtractedSourceDetails {

        private String sourceClassName;

        private String typeArg;
    }

    public static FunctionDetails convert(SourceConfig sourceConfig, ExtractedSourceDetails sourceDetails) throws IllegalArgumentException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static SourceConfig convertFromDetails(FunctionDetails functionDetails) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ExtractedSourceDetails validateAndExtractDetails(SourceConfig sourceConfig, ValidatableFunctionPackage sourceFunction, boolean validateConnectorConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SneakyThrows
    public static SourceConfig clone(SourceConfig sourceConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static SourceConfig validateUpdate(SourceConfig existingConfig, SourceConfig newConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void validateBatchSourceConfig(BatchSourceConfig batchSourceConfig) throws IllegalArgumentException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Map<String, Object> extractSourceConfig(Function.SourceSpec sourceSpec, String fqfn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BatchSourceConfig extractBatchSourceConfig(Map<String, Object> configMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Map<String, String> computeBatchSourceIntermediateTopicSubscriptions(Function.FunctionDetails details, String fqfn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String computeBatchSourceInstanceSubscriptionName(String tenant, String namespace, String sourceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TopicName computeBatchSourceIntermediateTopicName(String tenant, String namespace, String sourceName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isBatchSource(SourceConfig sourceConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void validateBatchSourceConfigUpdate(BatchSourceConfig existingConfig, BatchSourceConfig newConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void validateSourceConfig(SourceConfig sourceConfig, ValidatableFunctionPackage sourceFunction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void validateSourceConfig(SourceConfig sourceConfig, Class configClass) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
