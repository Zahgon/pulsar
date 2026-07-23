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
package org.apache.pulsar.functions.worker.rest.api;

import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.functions.auth.FunctionAuthUtils.getFunctionAuthData;
import static org.apache.pulsar.functions.utils.FunctionCommon.isFunctionCodeBuiltin;
import static org.apache.pulsar.functions.worker.rest.RestUtils.throwUnavailableException;
import com.google.protobuf.ByteString;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Response;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.functions.UpdateOptionsImpl;
import org.apache.pulsar.common.functions.Utils;
import org.apache.pulsar.common.io.ConfigFieldDefinition;
import org.apache.pulsar.common.io.ConnectorDefinition;
import org.apache.pulsar.common.io.SinkConfig;
import org.apache.pulsar.common.policies.data.ExceptionInformation;
import org.apache.pulsar.common.policies.data.SinkStatus;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.auth.FunctionAuthData;
import org.apache.pulsar.functions.instance.InstanceUtils;
import org.apache.pulsar.functions.proto.Function;
import org.apache.pulsar.functions.proto.InstanceCommunication;
import org.apache.pulsar.functions.utils.ComponentTypeUtils;
import org.apache.pulsar.functions.utils.FunctionFilePackage;
import org.apache.pulsar.functions.utils.FunctionMetaDataUtils;
import org.apache.pulsar.functions.utils.SinkConfigUtils;
import org.apache.pulsar.functions.utils.ValidatableFunctionPackage;
import org.apache.pulsar.functions.utils.io.Connector;
import org.apache.pulsar.functions.worker.FunctionMetaDataManager;
import org.apache.pulsar.functions.worker.PulsarWorkerService;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.functions.worker.WorkerUtils;
import org.apache.pulsar.functions.worker.service.api.Sinks;
import org.glassfish.jersey.media.multipart.FormDataContentDisposition;

@Slf4j
public class SinksImpl extends ComponentImpl implements Sinks<PulsarWorkerService> {

    public SinksImpl(Supplier<PulsarWorkerService> workerServiceSupplier) {
        super(workerServiceSupplier, Function.FunctionDetails.ComponentType.SINK);
    }

    @Override
    public void registerSink(final String tenant, final String namespace, final String sinkName, final InputStream uploadedInputStream, final FormDataContentDisposition fileDetail, final String sinkPkgUrl, final SinkConfig sinkConfig, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateSink(final String tenant, final String namespace, final String sinkName, final InputStream uploadedInputStream, final FormDataContentDisposition fileDetail, final String sinkPkgUrl, final SinkConfig sinkConfig, final AuthenticationParameters authParams, UpdateOptionsImpl updateOptions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void setTransformFunctionPackageLocation(Function.FunctionMetaData.Builder functionMetaDataBuilder, Function.FunctionDetails functionDetails, String transformFunction) {
        File functionPackageFile = null;
        try {
            String builtin = functionDetails.getBuiltin();
            if (isBlank(builtin)) {
                functionPackageFile = getPackageFile(Function.FunctionDetails.ComponentType.FUNCTION, transformFunction);
            }
            Function.PackageLocationMetaData.Builder functionPackageLocation = getFunctionPackageLocation(functionMetaDataBuilder.build(), transformFunction, null, functionPackageFile, functionDetails.getName() + "__sink-function", Function.FunctionDetails.ComponentType.FUNCTION, builtin);
            functionMetaDataBuilder.setTransformFunctionPackageLocation(functionPackageLocation);
        } catch (Exception e) {
            log.error("Failed process {} {}/{}/{} extra function package: ", ComponentTypeUtils.toString(componentType), functionDetails.getTenant(), functionDetails.getNamespace(), functionDetails.getName(), e);
            throw new RestException(Response.Status.INTERNAL_SERVER_ERROR, e.getMessage());
        } finally {
            if (functionPackageFile != null && functionPackageFile.exists()) {
                if (!transformFunction.startsWith(Utils.FILE)) {
                    functionPackageFile.delete();
                }
            }
        }
    }

    private class GetSinkStatus extends GetStatus<SinkStatus, SinkStatus.SinkInstanceStatus.SinkInstanceStatusData> {

        @Override
        public SinkStatus.SinkInstanceStatus.SinkInstanceStatusData notScheduledInstance() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SinkStatus.SinkInstanceStatus.SinkInstanceStatusData fromFunctionStatusProto(InstanceCommunication.FunctionStatus status, String assignedWorkerId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SinkStatus.SinkInstanceStatus.SinkInstanceStatusData notRunning(String assignedWorkerId, String error) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SinkStatus getStatus(final String tenant, final String namespace, final String name, final Collection<Function.Assignment> assignments, final URI uri) throws PulsarAdminException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SinkStatus getStatusExternal(final String tenant, final String namespace, final String name, final int parallelism) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public SinkStatus emptyStatus(final int parallelism) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private ExceptionInformation getExceptionInformation(InstanceCommunication.FunctionStatus.ExceptionInformation exceptionEntry) {
        ExceptionInformation exceptionInformation = new ExceptionInformation();
        exceptionInformation.setTimestampMs(exceptionEntry.getMsSinceEpoch());
        exceptionInformation.setExceptionString(exceptionEntry.getExceptionString());
        return exceptionInformation;
    }

    @Override
    public SinkStatus.SinkInstanceStatus.SinkInstanceStatusData getSinkInstanceStatus(final String tenant, final String namespace, final String sinkName, final String instanceId, final URI uri, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SinkStatus getSinkStatus(final String tenant, final String namespace, final String componentName, final URI uri, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SinkConfig getSinkInfo(final String tenant, final String namespace, final String componentName, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<ConnectorDefinition> getSinkList() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<ConfigFieldDefinition> getSinkConfigDefinition(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Function.FunctionDetails validateUpdateRequestParams(final String tenant, final String namespace, final String sinkName, final SinkConfig sinkConfig, final File sinkPackageFile) throws IOException, PulsarAdminException {
        // The rest end points take precedence over whatever is there in sinkConfig
        sinkConfig.setTenant(tenant);
        sinkConfig.setNamespace(namespace);
        sinkConfig.setName(sinkName);
        org.apache.pulsar.common.functions.Utils.inferMissingArguments(sinkConfig);
        ValidatableFunctionPackage connectorFunctionPackage = null;
        // check if sink is builtin and extract classloader
        if (!StringUtils.isEmpty(sinkConfig.getArchive())) {
            String archive = sinkConfig.getArchive();
            if (archive.startsWith(org.apache.pulsar.common.functions.Utils.BUILTIN)) {
                archive = archive.replaceFirst("^builtin://", "");
                Connector connector = worker().getConnectorsManager().getConnector(archive);
                // check if builtin connector exists
                if (connector == null) {
                    throw new IllegalArgumentException("Built-in sink is not available");
                }
                connectorFunctionPackage = connector.getConnectorFunctionPackage();
            }
        }
        boolean shouldCloseFunctionPackage = false;
        ValidatableFunctionPackage transformFunctionPackage = null;
        boolean shouldCloseTransformFunctionPackage = false;
        try {
            // if sink is not builtin, attempt to extract classloader from package file if it exists
            WorkerConfig workerConfig = worker().getWorkerConfig();
            if (connectorFunctionPackage == null && sinkPackageFile != null) {
                connectorFunctionPackage = new FunctionFilePackage(sinkPackageFile, workerConfig.getNarExtractionDirectory(), workerConfig.getEnableClassloadingOfExternalFiles(), ConnectorDefinition.class);
                shouldCloseFunctionPackage = true;
            }
            if (connectorFunctionPackage == null) {
                throw new IllegalArgumentException("Sink package is not provided");
            }
            if (isNotBlank(sinkConfig.getTransformFunction())) {
                transformFunctionPackage = getBuiltinFunctionPackage(sinkConfig.getTransformFunction());
                if (transformFunctionPackage == null) {
                    File functionPackageFile = getPackageFile(Function.FunctionDetails.ComponentType.FUNCTION, sinkConfig.getTransformFunction());
                    transformFunctionPackage = new FunctionFilePackage(functionPackageFile, workerConfig.getNarExtractionDirectory(), workerConfig.getEnableClassloadingOfExternalFiles(), ConnectorDefinition.class);
                    shouldCloseTransformFunctionPackage = true;
                }
                if (transformFunctionPackage == null) {
                    throw new IllegalArgumentException("Transform Function package not found");
                }
            }
            SinkConfigUtils.ExtractedSinkDetails sinkDetails = SinkConfigUtils.validateAndExtractDetails(sinkConfig, connectorFunctionPackage, transformFunctionPackage, workerConfig.getValidateConnectorConfig());
            return SinkConfigUtils.convert(sinkConfig, sinkDetails);
        } finally {
            if (shouldCloseFunctionPackage && connectorFunctionPackage instanceof AutoCloseable) {
                try {
                    ((AutoCloseable) connectorFunctionPackage).close();
                } catch (Exception e) {
                    log.error("Failed to connector function file", e);
                }
            }
            if (shouldCloseTransformFunctionPackage && transformFunctionPackage instanceof AutoCloseable) {
                try {
                    ((AutoCloseable) transformFunctionPackage).close();
                } catch (Exception e) {
                    log.error("Failed to close transform function file", e);
                }
            }
        }
    }
}
