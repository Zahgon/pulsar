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
import com.google.protobuf.AbstractMessage.Builder;
import com.google.protobuf.MessageOrBuilder;
import com.google.protobuf.util.JsonFormat;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLConnection;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.bytebuddy.description.type.TypeDefinition;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.description.type.TypeList;
import net.bytebuddy.pool.TypePool;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.auth.AuthenticationDataBasic;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.Utils;
import org.apache.pulsar.functions.api.Function;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.api.WindowFunction;
import org.apache.pulsar.functions.proto.Function.FunctionDetails.ComponentType;
import org.apache.pulsar.functions.proto.Function.FunctionDetails.Runtime;
import org.apache.pulsar.io.core.BatchSource;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.Source;

/**
 * Utils used for runtime.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class FunctionCommon {

    public static String printJson(MessageOrBuilder msg) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void mergeJson(String json, Builder builder) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static int findAvailablePort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TypeDefinition[] getFunctionTypes(FunctionConfig functionConfig, TypePool typePool) throws ClassNotFoundException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TypeDefinition[] getFunctionTypes(FunctionConfig functionConfig, TypeDefinition functionClass) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TypeDefinition[] getFunctionTypes(TypeDefinition userClass, boolean isWindowConfigPresent) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static TypeList.Generic resolveInterfaceTypeArguments(TypeDefinition userClass, Class<?> interfaceClass) {
        if (!interfaceClass.isInterface()) {
            throw new IllegalArgumentException("interfaceClass must be an interface");
        }
        for (TypeDescription.Generic interfaze : userClass.getInterfaces()) {
            if (interfaze.asErasure().isAssignableTo(interfaceClass)) {
                return interfaze.getTypeArguments();
            }
        }
        if (userClass.getSuperClass() != null) {
            return resolveInterfaceTypeArguments(userClass.getSuperClass(), interfaceClass);
        }
        return null;
    }

    public static TypeDescription.Generic[] getRawFunctionTypes(TypeDefinition userClass, boolean isWindowConfigPresent) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Class<?> getFunctionClassParent(TypeDefinition userClass, boolean isWindowConfigPresent) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Runtime convertRuntime(FunctionConfig.Runtime runtime) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static FunctionConfig.Runtime convertRuntime(Runtime runtime) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static org.apache.pulsar.functions.proto.Function.ProcessingGuarantees convertProcessingGuarantee(FunctionConfig.ProcessingGuarantees processingGuarantees) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static FunctionConfig.ProcessingGuarantees convertProcessingGuarantee(org.apache.pulsar.functions.proto.Function.ProcessingGuarantees processingGuarantees) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TypeDefinition getSourceType(String className, TypePool typePool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TypeDefinition getSourceType(TypeDefinition sourceClass) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TypeDefinition getSinkType(String className, TypePool typePool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TypeDefinition getSinkType(TypeDefinition sinkClass) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void downloadFromHttpUrl(String destPkgUrl, File targetFile) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static File createPkgTempFile() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static File extractFileFromPkgURL(String destPkgUrl) throws IOException, URISyntaxException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getFullyQualifiedInstanceId(org.apache.pulsar.functions.proto.Function.Instance instance) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getFullyQualifiedInstanceId(String tenant, String namespace, String functionName, int instanceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static final long getSequenceId(MessageId messageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static final MessageId getMessageId(long sequenceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getUniquePackageName(String packageName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getStateNamespace(String tenant, String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getFullyQualifiedName(org.apache.pulsar.functions.proto.Function.FunctionDetails functionDetails) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getFullyQualifiedName(String tenant, String namespace, String functionName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String extractTenantFromFullyQualifiedName(String fqfn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String extractNamespaceFromFullyQualifiedName(String fqfn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String extractNameFromFullyQualifiedName(String fqfn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String extractFromFullyQualifiedName(String fqfn, int index) {
        String[] parts = fqfn.split("/");
        if (parts.length >= 3) {
            return parts[index];
        }
        throw new RuntimeException("Invalid Fully Qualified Function Name " + fqfn);
    }

    public static double roundDecimal(double value, int places) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String capFirstLetter(Enum en) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isFunctionCodeBuiltin(org.apache.pulsar.functions.proto.Function.FunctionDetailsOrBuilder functionDetail) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isFunctionCodeBuiltin(org.apache.pulsar.functions.proto.Function.FunctionDetailsOrBuilder functionDetails, ComponentType componentType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static SubscriptionInitialPosition convertFromFunctionDetailsSubscriptionPosition(org.apache.pulsar.functions.proto.Function.SubscriptionPosition subscriptionPosition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompressionType convertFromFunctionDetailsCompressionType(org.apache.pulsar.functions.proto.Function.CompressionType compressionType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static org.apache.pulsar.functions.proto.Function.CompressionType convertFromCompressionType(CompressionType compressionType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
