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

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.functions.utils.FunctionCommon.createPkgTempFile;
import static org.apache.pulsar.functions.utils.FunctionCommon.getUniquePackageName;
import static org.apache.pulsar.functions.worker.rest.RestUtils.throwUnavailableException;
import com.google.common.base.Utf8;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import javax.ws.rs.core.StreamingOutput;
import javax.ws.rs.core.UriBuilder;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.FunctionsImpl;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SchemaSerializationException;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.FunctionState;
import org.apache.pulsar.common.functions.Utils;
import org.apache.pulsar.common.functions.WorkerInfo;
import org.apache.pulsar.common.io.ConnectorDefinition;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.FunctionInstanceStatsDataImpl;
import org.apache.pulsar.common.policies.data.FunctionStatsImpl;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.api.state.StateValue;
import org.apache.pulsar.functions.instance.InstanceUtils;
import org.apache.pulsar.functions.instance.state.DefaultStateStore;
import org.apache.pulsar.functions.proto.Function;
import org.apache.pulsar.functions.proto.Function.FunctionDetails;
import org.apache.pulsar.functions.proto.Function.FunctionMetaData;
import org.apache.pulsar.functions.proto.Function.PackageLocationMetaData;
import org.apache.pulsar.functions.proto.Function.SinkSpec;
import org.apache.pulsar.functions.proto.Function.SourceSpec;
import org.apache.pulsar.functions.proto.InstanceCommunication;
import org.apache.pulsar.functions.runtime.RuntimeSpawner;
import org.apache.pulsar.functions.utils.ComponentTypeUtils;
import org.apache.pulsar.functions.utils.FunctionCommon;
import org.apache.pulsar.functions.utils.FunctionConfigUtils;
import org.apache.pulsar.functions.utils.FunctionMetaDataUtils;
import org.apache.pulsar.functions.utils.ValidatableFunctionPackage;
import org.apache.pulsar.functions.utils.functions.FunctionArchive;
import org.apache.pulsar.functions.utils.io.Connector;
import org.apache.pulsar.functions.worker.FunctionMetaDataManager;
import org.apache.pulsar.functions.worker.FunctionRuntimeInfo;
import org.apache.pulsar.functions.worker.FunctionRuntimeManager;
import org.apache.pulsar.functions.worker.PulsarWorkerService;
import org.apache.pulsar.functions.worker.WorkerService;
import org.apache.pulsar.functions.worker.WorkerUtils;
import org.apache.pulsar.functions.worker.service.api.Component;
import org.apache.pulsar.packages.management.core.common.PackageMetadata;
import org.apache.pulsar.packages.management.core.common.PackageName;
import org.glassfish.jersey.media.multipart.FormDataContentDisposition;

@Slf4j
public abstract class ComponentImpl implements Component<PulsarWorkerService> {

    protected final Supplier<PulsarWorkerService> workerServiceSupplier;

    protected final Function.FunctionDetails.ComponentType componentType;

    public ComponentImpl(Supplier<PulsarWorkerService> workerServiceSupplier, Function.FunctionDetails.ComponentType componentType) {
        this.workerServiceSupplier = workerServiceSupplier;
        this.componentType = componentType;
    }

    protected abstract class GetStatus<X, T> {

        public abstract T notScheduledInstance();

        public abstract T fromFunctionStatusProto(InstanceCommunication.FunctionStatus status, String assignedWorkerId);

        public abstract T notRunning(String assignedWorkerId, String error);

        public T getComponentInstanceStatus(final String tenant, final String namespace, final String name, final int instanceId, final URI uri) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public abstract X getStatus(String tenant, String namespace, String name, Collection<Function.Assignment> assignments, URI uri) throws PulsarAdminException;

        public abstract X getStatusExternal(String tenant, String namespace, String name, int parallelism);

        public abstract X emptyStatus(int parallelism);

        public X getComponentStatus(final String tenant, final String namespace, final String name, final URI uri) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    public PulsarWorkerService worker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean isWorkerServiceAvailable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    PackageLocationMetaData.Builder getFunctionPackageLocation(final FunctionMetaData functionMetaData, final String functionPkgUrl, final FormDataContentDisposition fileDetail, final File uploadedInputStreamAsFile) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    PackageLocationMetaData.Builder getFunctionPackageLocation(final FunctionMetaData functionMetaData, final String functionPkgUrl, final FormDataContentDisposition fileDetail, final File uploadedInputStreamAsFile, final String componentName, final FunctionDetails.ComponentType componentType, final String builtin) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void deregisterFunction(final String tenant, final String namespace, final String componentName, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void deleteComponentFromStorage(String tenant, String namespace, String componentName, String functionPackagePath) {
        if (!functionPackagePath.startsWith(Utils.HTTP) && !functionPackagePath.startsWith(Utils.FILE) && !functionPackagePath.startsWith(Utils.BUILTIN) && !worker().getWorkerConfig().isFunctionsWorkerEnablePackageManagement()) {
            try {
                WorkerUtils.deleteFromBookkeeper(worker().getDlogNamespace(), functionPackagePath);
            } catch (IOException e) {
                log.error("{}/{}/{} Failed to cleanup package in BK with path {}", tenant, namespace, componentName, functionPackagePath, e);
            }
        }
    }

    @Override
    public FunctionConfig getFunctionInfo(final String tenant, final String namespace, final String componentName, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void stopFunctionInstance(final String tenant, final String namespace, final String componentName, final String instanceId, final URI uri, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void startFunctionInstance(final String tenant, final String namespace, final String componentName, final String instanceId, final URI uri, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    public void changeFunctionInstanceStatus(final String tenant, final String namespace, final String componentName, final String instanceId, final boolean start, final URI uri, final String clientRole, final AuthenticationDataSource clientAuthenticationDataHttps) {
        AuthenticationParameters authParams = AuthenticationParameters.builder().clientRole(clientRole).clientAuthenticationDataSource(clientAuthenticationDataHttps).build();
        changeFunctionInstanceStatus(tenant, namespace, componentName, instanceId, start, uri, authParams);
    }

    public void changeFunctionInstanceStatus(final String tenant, final String namespace, final String componentName, final String instanceId, final boolean start, final URI uri, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void restartFunctionInstance(final String tenant, final String namespace, final String componentName, final String instanceId, final URI uri, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void stopFunctionInstances(final String tenant, final String namespace, final String componentName, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void startFunctionInstances(final String tenant, final String namespace, final String componentName, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    public void changeFunctionStatusAllInstances(final String tenant, final String namespace, final String componentName, final boolean start, final String clientRole, final AuthenticationDataSource clientAuthenticationDataHttps) {
        AuthenticationParameters authParams = AuthenticationParameters.builder().clientRole(clientRole).clientAuthenticationDataSource(clientAuthenticationDataHttps).build();
        changeFunctionStatusAllInstances(tenant, namespace, componentName, start, authParams);
    }

    public void changeFunctionStatusAllInstances(final String tenant, final String namespace, final String componentName, final boolean start, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void restartFunctionInstances(final String tenant, final String namespace, final String componentName, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FunctionStatsImpl getFunctionStats(final String tenant, final String namespace, final String componentName, final URI uri, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FunctionInstanceStatsDataImpl getFunctionsInstanceStats(final String tenant, final String namespace, final String componentName, final String instanceId, final URI uri, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<String> listFunctions(final String tenant, final String namespace, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void updateRequest(FunctionMetaData existingFunctionMetaData, final FunctionMetaData functionMetaData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<ConnectorDefinition> getListOfConnectors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void reloadConnectors(AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String triggerFunction(final String tenant, final String namespace, final String functionName, final String input, final InputStream uploadedInputStream, final String topic, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public FunctionState getFunctionState(final String tenant, final String namespace, final String functionName, final String key, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void putFunctionState(final String tenant, final String namespace, final String functionName, final String key, final FunctionState state, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void uploadFunction(final InputStream uploadedInputStream, final String path, AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public StreamingOutput downloadFunction(String tenant, String namespace, String componentName, AuthenticationParameters authParams, boolean transformFunction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private StreamingOutput getStreamingOutput(String pkgPath) {
        return getStreamingOutput(pkgPath, null);
    }

    private StreamingOutput getStreamingOutput(String pkgPath, FunctionDetails.ComponentType componentType) {
        return output -> {
            if (pkgPath.startsWith(Utils.HTTP)) {
                if (!worker().getPackageUrlValidator().isValidPackageUrl(componentType, pkgPath)) {
                    throw new IllegalArgumentException("Invalid package url: " + pkgPath);
                }
                URL url = URI.create(pkgPath).toURL();
                try (InputStream inputStream = url.openStream()) {
                    IOUtils.copy(inputStream, output);
                }
            } else if (pkgPath.startsWith(Utils.FILE)) {
                if (!worker().getPackageUrlValidator().isValidPackageUrl(componentType, pkgPath)) {
                    throw new IllegalArgumentException("Invalid package url: " + pkgPath);
                }
                URI url = URI.create(pkgPath);
                File file = new File(url.getPath());
                Files.copy(file.toPath(), output);
            } else if (pkgPath.startsWith(Utils.BUILTIN) && !worker().getWorkerConfig().getUploadBuiltinSinksSources()) {
                Path narPath = getBuiltinArchivePath(pkgPath, componentType);
                log.info("Loading {} from {}", pkgPath, narPath);
                try (InputStream in = new FileInputStream(narPath.toString())) {
                    IOUtils.copy(in, output, 1024);
                    output.flush();
                }
            } else if (worker().getWorkerConfig().isFunctionsWorkerEnablePackageManagement()) {
                try {
                    File file = downloadPackageFile(worker(), pkgPath);
                    try (InputStream in = new FileInputStream(file)) {
                        IOUtils.copy(in, output, 1024);
                        output.flush();
                    }
                } catch (Exception e) {
                    log.error("Failed download package {} from packageManagement Service", pkgPath, e);
                }
            } else {
                WorkerUtils.downloadFromBookkeeper(worker().getDlogNamespace(), output, pkgPath);
            }
        };
    }

    private Path getBuiltinArchivePath(String pkgPath, FunctionDetails.ComponentType componentType) {
        String type = pkgPath.replaceFirst("^builtin://", "");
        if (!FunctionDetails.ComponentType.FUNCTION.equals(componentType)) {
            Connector connector = worker().getConnectorsManager().getConnector(type);
            if (connector != null) {
                return connector.getArchivePath();
            }
            if (componentType != null) {
                throw new IllegalStateException("Didn't find " + type + " in built-in connectors");
            }
        }
        FunctionArchive function = worker().getFunctionsManager().getFunction(type);
        if (function != null) {
            return function.getArchivePath();
        }
        if (componentType != null) {
            throw new IllegalStateException("Didn't find " + type + " in built-in functions");
        }
        throw new IllegalStateException("Didn't find " + type + " in built-in connectors or functions");
    }

    @Override
    public StreamingOutput downloadFunction(final String path, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void validateListFunctionRequestParams(final String tenant, final String namespace) throws IllegalArgumentException {
        if (tenant == null) {
            throw new IllegalArgumentException("Tenant is not provided");
        }
        if (namespace == null) {
            throw new IllegalArgumentException("Namespace is not provided");
        }
    }

    protected void validateGetFunctionInstanceRequestParams(final String tenant, final String namespace, final String componentName, final FunctionDetails.ComponentType componentType, final String instanceId) throws IllegalArgumentException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void validateGetFunctionRequestParams(String tenant, String namespace, String subject, FunctionDetails.ComponentType componentType) throws IllegalArgumentException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void validateDeregisterRequestParams(String tenant, String namespace, String subject, FunctionDetails.ComponentType componentType) throws IllegalArgumentException {
        if (tenant == null) {
            throw new IllegalArgumentException("Tenant is not provided");
        }
        if (namespace == null) {
            throw new IllegalArgumentException("Namespace is not provided");
        }
        if (subject == null) {
            throw new IllegalArgumentException(ComponentTypeUtils.toString(componentType) + " name is not provided");
        }
    }

    private void validateFunctionStateParams(final String tenant, final String namespace, final String functionName, final String key) throws IllegalArgumentException {
        if (tenant == null) {
            throw new IllegalArgumentException("Tenant is not provided");
        }
        if (namespace == null) {
            throw new IllegalArgumentException("Namespace is not provided");
        }
        if (functionName == null) {
            throw new IllegalArgumentException(ComponentTypeUtils.toString(componentType) + " name is not provided");
        }
        if (key == null) {
            throw new IllegalArgumentException("Key is not provided");
        }
    }

    private String getFunctionCodeBuiltin(FunctionDetails functionDetails, FunctionDetails.ComponentType componentType) {
        if (componentType == FunctionDetails.ComponentType.SOURCE && functionDetails.hasSource()) {
            SourceSpec sourceSpec = functionDetails.getSource();
            if (!isEmpty(sourceSpec.getBuiltin())) {
                return sourceSpec.getBuiltin();
            }
        }
        if (componentType == FunctionDetails.ComponentType.SINK && functionDetails.hasSink()) {
            SinkSpec sinkSpec = functionDetails.getSink();
            if (!isEmpty(sinkSpec.getBuiltin())) {
                return sinkSpec.getBuiltin();
            }
        }
        if (componentType == FunctionDetails.ComponentType.FUNCTION) {
            if (!isEmpty(functionDetails.getBuiltin())) {
                return functionDetails.getBuiltin();
            }
        }
        return null;
    }

    private void validateTriggerRequestParams(final String tenant, final String namespace, final String functionName, final String topic, final String input, final InputStream uploadedInputStream) {
        // Note : Checking topic is not required it can be null
        if (tenant == null) {
            throw new IllegalArgumentException("Tenant is not provided");
        }
        if (namespace == null) {
            throw new IllegalArgumentException("Namespace is not provided");
        }
        if (functionName == null) {
            throw new IllegalArgumentException("Function name is not provided");
        }
        if (uploadedInputStream == null && input == null) {
            throw new IllegalArgumentException("Trigger Data is not provided");
        }
    }

    private void throwStateStoreUnvailableResponse() {
        throw new RestException(Status.SERVICE_UNAVAILABLE, "State storage client is not done initializing. " + "Please try again in a little while.");
    }

    public static String createPackagePath(String tenant, String namespace, String functionName, String fileName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @deprecated use {@link #isAuthorizedRole(String, String, AuthenticationParameters)} instead.
     */
    @Deprecated
    public boolean isAuthorizedRole(String tenant, String namespace, String clientRole, AuthenticationDataSource authenticationData) throws PulsarAdminException {
        AuthenticationParameters authParams = AuthenticationParameters.builder().clientRole(clientRole).clientAuthenticationDataSource(authenticationData).build();
        return isAuthorizedRole(tenant, namespace, authParams);
    }

    public boolean isAuthorizedRole(String tenant, String namespace, AuthenticationParameters authParams) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void throwRestExceptionIfUnauthorizedForNamespace(String tenant, String namespace, String componentName, String action, AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    protected void componentStatusRequestValidate(final String tenant, final String namespace, final String componentName, final String clientRole, final AuthenticationDataSource clientAuthenticationDataHttps) {
        AuthenticationParameters authParams = AuthenticationParameters.builder().clientRole(clientRole).clientAuthenticationDataSource(clientAuthenticationDataHttps).build();
        componentStatusRequestValidate(tenant, namespace, componentName, authParams);
    }

    protected void componentStatusRequestValidate(final String tenant, final String namespace, final String componentName, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Deprecated
    protected void componentInstanceStatusRequestValidate(final String tenant, final String namespace, final String componentName, final int instanceId, final String clientRole, final AuthenticationDataSource clientAuthenticationDataHttps) {
        AuthenticationParameters authParams = AuthenticationParameters.builder().clientRole(clientRole).clientAuthenticationDataSource(clientAuthenticationDataHttps).build();
        componentInstanceStatusRequestValidate(tenant, namespace, componentName, instanceId, authParams);
    }

    protected void componentInstanceStatusRequestValidate(final String tenant, final String namespace, final String componentName, final int instanceId, final AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isSuperUser(AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @deprecated use {@link #isSuperUser(AuthenticationParameters)}
     */
    @Deprecated
    public boolean isSuperUser(String clientRole, AuthenticationDataSource authenticationData) {
        AuthenticationParameters authParams = AuthenticationParameters.builder().clientRole(clientRole).clientAuthenticationDataSource(authenticationData).build();
        return isSuperUser(authParams);
    }

    /**
     * @deprecated use {@link #isSuperUser(AuthenticationParameters)}
     */
    @Deprecated
    public boolean allowFunctionOps(NamespaceName namespaceName, String role, AuthenticationDataSource authenticationData) {
        AuthenticationParameters authParams = AuthenticationParameters.builder().clientRole(role).clientAuthenticationDataSource(authenticationData).build();
        return allowFunctionOps(namespaceName, authParams);
    }

    public boolean allowFunctionOps(NamespaceName namespaceName, AuthenticationParameters authParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalProcessFunctionRequest(final String tenant, final String namespace, final String functionName, final FunctionMetaData functionMetadata, boolean delete, String errorMsg) {
        try {
            if (worker().getLeaderService().isLeader()) {
                worker().getFunctionMetaDataManager().updateFunctionOnLeader(functionMetadata, delete);
            } else {
                FunctionsImpl functions = (FunctionsImpl) worker().getFunctionAdmin().functions();
                functions.updateOnWorkerLeader(tenant, namespace, functionName, functionMetadata.toByteArray(), delete);
            }
        } catch (PulsarAdminException e) {
            log.error(errorMsg, e);
            throw new RestException(e.getStatusCode(), e.getMessage());
        } catch (IllegalStateException e) {
            throw new RestException(Status.INTERNAL_SERVER_ERROR, e.getMessage());
        } catch (IllegalArgumentException e) {
            throw new RestException(Status.BAD_REQUEST, e.getMessage());
        }
    }

    static File downloadPackageFile(PulsarWorkerService worker, String packageName) throws IOException, PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected File getPackageFile(FunctionDetails.ComponentType componentType, String functionPkgUrl, String existingPackagePath, InputStream uploadedInputStream) throws IOException, PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected File getPackageFile(FunctionDetails.ComponentType componentType, String functionPkgUrl) throws IOException, PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ValidatableFunctionPackage getBuiltinFunctionPackage(String archive) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
