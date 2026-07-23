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
package org.apache.pulsar.functions.runtime.kubernetes;

import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.commons.lang3.StringUtils.isNotEmpty;
import static org.apache.commons.lang3.StringUtils.left;
import static org.apache.pulsar.functions.auth.FunctionAuthUtils.getFunctionAuthData;
import static org.apache.pulsar.functions.utils.FunctionCommon.roundDecimal;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.gson.Gson;
import com.google.protobuf.Empty;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.kubernetes.client.custom.Quantity;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.AppsV1Api;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1Container;
import io.kubernetes.client.openapi.models.V1ContainerPort;
import io.kubernetes.client.openapi.models.V1EnvVar;
import io.kubernetes.client.openapi.models.V1EnvVarSource;
import io.kubernetes.client.openapi.models.V1LabelSelector;
import io.kubernetes.client.openapi.models.V1ObjectFieldSelector;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1PodList;
import io.kubernetes.client.openapi.models.V1PodSpec;
import io.kubernetes.client.openapi.models.V1PodTemplateSpec;
import io.kubernetes.client.openapi.models.V1ResourceRequirements;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServicePort;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import io.kubernetes.client.openapi.models.V1StatefulSet;
import io.kubernetes.client.openapi.models.V1StatefulSetSpec;
import io.kubernetes.client.openapi.models.V1Toleration;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.pulsar.functions.auth.KubernetesFunctionAuthProvider;
import org.apache.pulsar.functions.instance.AuthenticationConfig;
import org.apache.pulsar.functions.instance.InstanceConfig;
import org.apache.pulsar.functions.instance.InstanceUtils;
import org.apache.pulsar.functions.proto.Function;
import org.apache.pulsar.functions.proto.InstanceCommunication;
import org.apache.pulsar.functions.proto.InstanceCommunication.FunctionStatus;
import org.apache.pulsar.functions.proto.InstanceControlGrpc;
import org.apache.pulsar.functions.runtime.Runtime;
import org.apache.pulsar.functions.runtime.RuntimeUtils;
import org.apache.pulsar.functions.secretsproviderconfigurator.SecretsProviderConfigurator;
import org.apache.pulsar.functions.utils.Actions;
import org.apache.pulsar.functions.utils.FunctionCommon;

/**
 * Kubernetes based runtime for running functions.
 * This runtime provides the usual methods to start/stop/getfunctionstatus
 * interfaces to control the kubernetes job running function.
 * We first create a headless service and then a statefulset for starting function pods
 * Each function instance runs as a pod itself. The reason using statefulset as opposed
 * to a regular deployment is that functions require a unique instance_id for each instance.
 * The service abstraction is used for getting functionstatus.
 */
@Slf4j
@VisibleForTesting
public class KubernetesRuntime implements Runtime {

    private static final String ENV_SHARD_ID = "SHARD_ID";

    private static final int maxJobNameSize = 53;

    private static final int maxLabelSize = 63;

    public static final Pattern VALID_POD_NAME_REGEX = Pattern.compile("[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*", Pattern.CASE_INSENSITIVE);

    private static final String PULSARFUNCTIONS_CONTAINER_NAME = "pulsarfunction";

    private final AppsV1Api appsClient;

    private final CoreV1Api coreClient;

    static final List<String> TOLERATIONS = Collections.unmodifiableList(Arrays.asList("node.kubernetes.io/not-ready", "node.alpha.kubernetes.io/notReady", "node.alpha.kubernetes.io/unreachable"));

    private static final long GRPC_TIMEOUT_SECS = 5;

    private final boolean authenticationEnabled;

    // The thread that invokes the function
    @Getter
    private List<String> processArgs;

    @Getter
    private ManagedChannel[] channel;

    private InstanceControlGrpc.InstanceControlFutureStub[] stub;

    private InstanceConfig instanceConfig;

    private final String jobNamespace;

    private final String jobName;

    private final Map<String, String> customLabels;

    private final Map<String, String> functionDockerImages;

    private final String pulsarDockerImageName;

    private final String imagePullPolicy;

    private final String pulsarRootDir;

    private final String configAdminCLI;

    private final String userCodePkgUrl;

    private final String originalCodeFileName;

    private final String originalTransformFunctionFileName;

    private final String pulsarAdminUrl;

    private final SecretsProviderConfigurator secretsProviderConfigurator;

    private int percentMemoryPadding;

    private double cpuOverCommitRatio;

    private double memoryOverCommitRatio;

    private int gracePeriodSeconds;

    private final Optional<KubernetesFunctionAuthProvider> functionAuthDataCacheProvider;

    private final AuthenticationConfig authConfig;

    private Integer grpcPort;

    private Integer metricsPort;

    private String narExtractionDirectory;

    private final Optional<KubernetesManifestCustomizer> manifestCustomizer;

    private String functionInstanceClassPath;

    private String downloadDirectory;

    private final String kubernetesServiceDomainSuffix;

    KubernetesRuntime(AppsV1Api appsClient, CoreV1Api coreClient, String jobNamespace, String jobName, String kubernetesServiceDomainSuffix, Map<String, String> customLabels, Boolean installUserCodeDependencies, String pythonDependencyRepository, String pythonExtraDependencyRepository, String pulsarDockerImageName, Map<String, String> functionDockerImages, String imagePullPolicy, String pulsarRootDir, InstanceConfig instanceConfig, String instanceFile, String extraDependenciesDir, String logDirectory, String configAdminCLI, String userCodePkgUrl, String originalCodeFileName, String originalTransformFunctionFileName, String pulsarServiceUrl, String pulsarAdminUrl, String stateStorageServiceUrl, AuthenticationConfig authConfig, SecretsProviderConfigurator secretsProviderConfigurator, Integer expectedMetricsCollectionInterval, int percentMemoryPadding, double cpuOverCommitRatio, double memoryOverCommitRatio, int gracePeriodSeconds, Optional<KubernetesFunctionAuthProvider> functionAuthDataCacheProvider, boolean authenticationEnabled, Integer grpcPort, String narExtractionDirectory, Optional<KubernetesManifestCustomizer> manifestCustomizer, String functionInstanceClassPath, String downloadDirectory) throws Exception {
        this.appsClient = appsClient;
        this.coreClient = coreClient;
        this.instanceConfig = instanceConfig;
        this.jobNamespace = jobNamespace;
        this.jobName = jobName;
        this.kubernetesServiceDomainSuffix = kubernetesServiceDomainSuffix;
        this.customLabels = customLabels;
        this.functionDockerImages = functionDockerImages;
        this.pulsarDockerImageName = pulsarDockerImageName;
        this.imagePullPolicy = imagePullPolicy;
        this.pulsarRootDir = pulsarRootDir;
        this.configAdminCLI = configAdminCLI;
        this.userCodePkgUrl = userCodePkgUrl;
        this.downloadDirectory = // for backward comp
        isNotEmpty(downloadDirectory) ? downloadDirectory : this.pulsarRootDir;
        this.originalCodeFileName = this.downloadDirectory + "/" + RuntimeUtils.sanitizeFileName(originalCodeFileName);
        this.originalTransformFunctionFileName = isNotEmpty(originalTransformFunctionFileName) ? this.downloadDirectory + "/" + RuntimeUtils.sanitizeFileName(originalTransformFunctionFileName) : originalTransformFunctionFileName;
        this.pulsarAdminUrl = pulsarAdminUrl;
        this.secretsProviderConfigurator = secretsProviderConfigurator;
        this.percentMemoryPadding = percentMemoryPadding;
        this.cpuOverCommitRatio = cpuOverCommitRatio;
        this.memoryOverCommitRatio = memoryOverCommitRatio;
        this.gracePeriodSeconds = gracePeriodSeconds;
        this.authenticationEnabled = authenticationEnabled;
        this.manifestCustomizer = manifestCustomizer;
        this.functionInstanceClassPath = functionInstanceClassPath;
        String logConfigFile = null;
        String secretsProviderClassName = secretsProviderConfigurator.getSecretsProviderClassName(instanceConfig.getFunctionDetails());
        String secretsProviderConfig = null;
        if (secretsProviderConfigurator.getSecretsProviderConfig(instanceConfig.getFunctionDetails()) != null) {
            secretsProviderConfig = new Gson().toJson(secretsProviderConfigurator.getSecretsProviderConfig(instanceConfig.getFunctionDetails()));
        }
        switch(instanceConfig.getFunctionDetails().getRuntime()) {
            case JAVA:
                logConfigFile = "kubernetes_instance_log4j2.xml";
                break;
            case PYTHON:
                logConfigFile = pulsarRootDir + "/conf/functions-logging/console_logging_config.ini";
                break;
            case GO:
                break;
        }
        this.authConfig = authConfig;
        this.functionAuthDataCacheProvider = functionAuthDataCacheProvider;
        this.grpcPort = grpcPort;
        this.metricsPort = instanceConfig.hasValidMetricsPort() ? instanceConfig.getMetricsPort() : null;
        this.narExtractionDirectory = narExtractionDirectory;
        this.processArgs = new LinkedList<>();
        this.processArgs.addAll(RuntimeUtils.getArgsBeforeCmd(instanceConfig, extraDependenciesDir));
        if (instanceConfig.getFunctionDetails().getRuntime() == Function.FunctionDetails.Runtime.GO) {
            // before we run the command, make sure the go executable with correct permissions
            this.processArgs.add("chmod");
            this.processArgs.add("777");
            this.processArgs.add(this.originalCodeFileName);
            this.processArgs.add("&&");
        }
        // use exec to to launch function so that it gets launched in the foreground with the same PID as shell
        // so that when we kill the pod, the signal will get propagated to the function code
        this.processArgs.add("exec");
        this.processArgs.addAll(RuntimeUtils.getCmd(instanceConfig, instanceFile, extraDependenciesDir, logDirectory, this.originalCodeFileName, this.originalTransformFunctionFileName, pulsarServiceUrl, stateStorageServiceUrl, authConfig, "$" + ENV_SHARD_ID, grpcPort, -1L, logConfigFile, secretsProviderClassName, secretsProviderConfig, installUserCodeDependencies, pythonDependencyRepository, pythonExtraDependencyRepository, narExtractionDirectory, functionInstanceClassPath, true, pulsarAdminUrl));
        doChecks(instanceConfig.getFunctionDetails(), this.jobName);
    }

    @Override
    public void start() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void reinitialize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void setupGrpcChannelIfNeeded() {
        if (channel == null || stub == null) {
            channel = new ManagedChannel[instanceConfig.getFunctionDetails().getParallelism()];
            stub = new InstanceControlGrpc.InstanceControlFutureStub[instanceConfig.getFunctionDetails().getParallelism()];
            String jobName = createJobName(instanceConfig.getFunctionDetails(), this.jobName);
            for (int i = 0; i < instanceConfig.getFunctionDetails().getParallelism(); ++i) {
                String address = getServiceUrl(jobName, jobNamespace, i);
                channel[i] = ManagedChannelBuilder.forAddress(address, grpcPort).usePlaintext().build();
                stub[i] = InstanceControlGrpc.newFutureStub(channel[i]);
            }
        }
    }

    @Override
    public void join() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void stop() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Throwable getDeathException() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<FunctionStatus> getFunctionStatus(int instanceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<InstanceCommunication.MetricsData> getAndResetMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> resetMetrics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<InstanceCommunication.MetricsData> getMetrics(int instanceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getPrometheusMetrics() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isAlive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void submitService() throws Exception {
        final V1Service service = createService();
        log.info("Submitting the following service to k8 {}", coreClient.getApiClient().getJSON().serialize(service));
        String fqfn = FunctionCommon.getFullyQualifiedName(instanceConfig.getFunctionDetails());
        Actions.Action createService = Actions.Action.builder().actionName(String.format("Submitting service for function %s", fqfn)).numRetries(KubernetesRuntimeFactory.numRetries).sleepBetweenInvocationsMs(KubernetesRuntimeFactory.sleepBetweenRetriesMs).supplier(() -> {
            try {
                coreClient.createNamespacedService(jobNamespace, service).execute();
            } catch (ApiException e) {
                // already exists
                if (e.getCode() == HTTP_CONFLICT) {
                    log.warn("Service already present for function {}", fqfn);
                    return Actions.ActionResult.builder().success(true).build();
                }
                String errorMsg = e.getResponseBody() != null ? e.getResponseBody() : e.getMessage();
                return Actions.ActionResult.builder().success(false).errorMsg(errorMsg).build();
            }
            return Actions.ActionResult.builder().success(true).build();
        }).build();
        AtomicBoolean success = new AtomicBoolean(false);
        Actions.newBuilder().addAction(createService.toBuilder().onSuccess(ignored -> success.set(true)).build()).run();
        if (!success.get()) {
            throw new RuntimeException(String.format("Failed to create service for function %s", fqfn));
        }
    }

    @VisibleForTesting
    V1Service createService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void submitStatefulSet() throws Exception {
        final V1StatefulSet statefulSet = createStatefulSet();
        // Configure function authentication if needed
        if (authenticationEnabled) {
            functionAuthDataCacheProvider.ifPresent(kubernetesFunctionAuthProvider -> kubernetesFunctionAuthProvider.configureAuthDataStatefulSet(statefulSet, Optional.ofNullable(getFunctionAuthData(Optional.ofNullable(instanceConfig.getFunctionAuthenticationSpec())))));
        }
        log.info("Submitting the following spec to k8 {}", appsClient.getApiClient().getJSON().serialize(statefulSet));
        String fqfn = FunctionCommon.getFullyQualifiedName(instanceConfig.getFunctionDetails());
        Actions.Action createStatefulSet = Actions.Action.builder().actionName(String.format("Submitting statefulset for function %s", fqfn)).numRetries(KubernetesRuntimeFactory.numRetries).sleepBetweenInvocationsMs(KubernetesRuntimeFactory.sleepBetweenRetriesMs).supplier(() -> {
            try {
                appsClient.createNamespacedStatefulSet(jobNamespace, statefulSet).execute();
            } catch (ApiException e) {
                // already exists
                if (e.getCode() == HTTP_CONFLICT) {
                    log.warn("Statefulset already present for function {}", fqfn);
                    return Actions.ActionResult.builder().success(true).build();
                }
                String errorMsg = e.getResponseBody() != null ? e.getResponseBody() : e.getMessage();
                return Actions.ActionResult.builder().success(false).errorMsg(errorMsg).build();
            }
            return Actions.ActionResult.builder().success(true).build();
        }).build();
        AtomicBoolean success = new AtomicBoolean(false);
        Actions.newBuilder().addAction(createStatefulSet.toBuilder().onSuccess(ignored -> success.set(true)).build()).run();
        if (!success.get()) {
            throw new RuntimeException(String.format("Failed to create statefulset for function %s", fqfn));
        }
    }

    public void deleteStatefulSet() throws InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deleteService() throws InterruptedException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected List<String> getExecutorCommand() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private List<String> getDownloadCommand(Function.FunctionDetails functionDetails, String userCodeFilePath, boolean transformFunction) {
        return getDownloadCommand(functionDetails.getTenant(), functionDetails.getNamespace(), functionDetails.getName(), userCodeFilePath, transformFunction);
    }

    private List<String> getDownloadCommand(String tenant, String namespace, String name, String userCodeFilePath, boolean transformFunction) {
        ArrayList<String> cmd = new ArrayList<>(Arrays.asList(pulsarRootDir + configAdminCLI, "--admin-url", pulsarAdminUrl));
        // add auth plugin and parameters if necessary
        if (authenticationEnabled && authConfig != null) {
            if (isNotBlank(authConfig.getClientAuthenticationPlugin()) && isNotBlank(authConfig.getClientAuthenticationParameters())) {
                cmd.addAll(Arrays.asList("--auth-plugin", authConfig.getClientAuthenticationPlugin(), "--auth-params", authConfig.getClientAuthenticationParameters()));
            }
            if (authConfig.isTlsAllowInsecureConnection()) {
                cmd.add("--tls-allow-insecure");
            }
            if (authConfig.isTlsHostnameVerificationEnable()) {
                cmd.add("--tls-enable-hostname-verification");
            }
            if (isNotBlank(authConfig.getTlsTrustCertsFilePath())) {
                cmd.addAll(Arrays.asList("--tls-trust-cert-path", authConfig.getTlsTrustCertsFilePath()));
            }
        }
        cmd.addAll(Arrays.asList("functions", "download", "--tenant", tenant, "--namespace", namespace, "--name", name, "--destination-file", userCodeFilePath));
        if (transformFunction) {
            cmd.add("--transform-function");
        }
        return cmd;
    }

    private static String setShardIdEnvironmentVariableCommand() {
        return String.format("%s=${POD_NAME##*-} && echo shardId=${%s}", ENV_SHARD_ID, ENV_SHARD_ID);
    }

    @VisibleForTesting
    V1StatefulSet createStatefulSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private Map<String, String> getPrometheusAnnotations() {
        if (metricsPort != null) {
            final Map<String, String> annotations = new HashMap<>();
            annotations.put("prometheus.io/scrape", "true");
            annotations.put("prometheus.io/port", String.valueOf(metricsPort));
            return annotations;
        } else {
            return Collections.emptyMap();
        }
    }

    private Map<String, String> getLabels(Function.FunctionDetails functionDetails) {
        final Map<String, String> labels = new HashMap<>();
        Function.FunctionDetails.ComponentType componentType = InstanceUtils.calculateSubjectType(functionDetails);
        String component;
        switch(componentType) {
            case FUNCTION:
                component = "function";
                break;
            case SOURCE:
                component = "source";
                break;
            case SINK:
                component = "sink";
                break;
            default:
                component = "function";
                break;
        }
        labels.put("component", component);
        labels.put("namespace", toValidLabelName(functionDetails.getNamespace()));
        labels.put("tenant", toValidLabelName(functionDetails.getTenant()));
        labels.put("name", toValidLabelName(functionDetails.getName()));
        if (customLabels != null && !customLabels.isEmpty()) {
            customLabels.replaceAll((k, v) -> toValidLabelName(v));
            labels.putAll(customLabels);
        }
        return labels;
    }

    private V1PodSpec getPodSpec(List<String> instanceCommand, Function.Resources resource) {
        final V1PodSpec podSpec = new V1PodSpec();
        // set the termination period to 0 so pods can be deleted quickly
        podSpec.setTerminationGracePeriodSeconds(0L);
        // set the pod tolerations so pods are rescheduled when nodes go down
        // https://kubernetes.io/docs/concepts/configuration/taint-and-toleration/#taint-based-evictions
        podSpec.setTolerations(getTolerations());
        List<V1Container> containers = new LinkedList<>();
        containers.add(getFunctionContainer(instanceCommand, resource));
        podSpec.containers(containers);
        // Configure secrets
        secretsProviderConfigurator.configureKubernetesRuntimeSecretsProvider(podSpec, PULSARFUNCTIONS_CONTAINER_NAME, instanceConfig.getFunctionDetails());
        return podSpec;
    }

    private static List<V1Toleration> getTolerations() {
        final List<V1Toleration> tolerations = new ArrayList<>();
        TOLERATIONS.forEach(t -> {
            final V1Toleration toleration = new V1Toleration().key(t).operator("Exists").effect("NoExecute").tolerationSeconds(10L);
            tolerations.add(toleration);
        });
        return tolerations;
    }

    @VisibleForTesting
    V1Container getFunctionContainer(List<String> instanceCommand, Function.Resources resource) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private List<V1ContainerPort> getFunctionContainerPorts() {
        List<V1ContainerPort> ports = new ArrayList<>();
        ports.add(getGRPCPort());
        ports.add(getPrometheusPort());
        return ports;
    }

    private V1ContainerPort getGRPCPort() {
        final V1ContainerPort port = new V1ContainerPort();
        port.setName("grpc");
        port.setContainerPort(grpcPort);
        return port;
    }

    private V1ContainerPort getPrometheusPort() {
        final V1ContainerPort port = new V1ContainerPort();
        port.setName("prometheus");
        port.setContainerPort(metricsPort);
        return port;
    }

    public static String createJobName(Function.FunctionDetails functionDetails, String jobName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String toValidPodName(String ori) {
        return ori.toLowerCase().replaceAll("[^a-z0-9-\\.]", "-");
    }

    private static String toValidLabelName(String ori) {
        return left(ori.toLowerCase().replaceAll("[^a-zA-Z0-9-_\\.]", "-").replaceAll("^[^a-zA-Z0-9]", "0").replaceAll("[^a-zA-Z0-9]$", "0"), maxLabelSize);
    }

    private static String createJobName(String jobName, String tenant, String namespace, String functionName) {
        final String convertedJobName = toValidPodName(jobName);
        // use of customRuntimeOptions 'jobName' may cause naming collisions,
        // add a short hash here to avoid it
        final String hashName = String.format("%s-%s-%s-%s", jobName, tenant, namespace, functionName);
        final String shortHash = DigestUtils.sha1Hex(hashName).toLowerCase().substring(0, 8);
        return convertedJobName + "-" + shortHash;
    }

    private static String createJobName(String tenant, String namespace, String functionName) {
        final String jobNameBase = String.format("%s-%s-%s", tenant, namespace, functionName);
        final String jobName = "pf-" + jobNameBase;
        final String convertedJobName = toValidPodName(jobName);
        if (jobName.equals(convertedJobName)) {
            return jobName;
        }
        // toValidPodName may cause naming collisions, add a short hash here to avoid it
        final String shortHash = DigestUtils.sha1Hex(jobNameBase).toLowerCase().substring(0, 8);
        return convertedJobName + "-" + shortHash;
    }

    @VisibleForTesting
    String getServiceUrl(String jobName, String jobNamespace, int instanceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void doChecks(Function.FunctionDetails functionDetails, String overridenJobName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
