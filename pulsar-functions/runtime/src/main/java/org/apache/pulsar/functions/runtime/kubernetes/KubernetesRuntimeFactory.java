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

import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotEmpty;
import static org.apache.pulsar.functions.auth.FunctionAuthUtils.getFunctionAuthData;
import com.google.common.annotations.VisibleForTesting;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.Configuration;
import io.kubernetes.client.openapi.apis.AppsV1Api;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1ConfigMap;
import io.kubernetes.client.util.Config;
import java.lang.reflect.Field;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Optional;
import java.util.Timer;
import java.util.TimerTask;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.functions.Resources;
import org.apache.pulsar.functions.auth.FunctionAuthProvider;
import org.apache.pulsar.functions.auth.KubernetesFunctionAuthProvider;
import org.apache.pulsar.functions.instance.AuthenticationConfig;
import org.apache.pulsar.functions.instance.InstanceConfig;
import org.apache.pulsar.functions.proto.Function;
import org.apache.pulsar.functions.runtime.RuntimeCustomizer;
import org.apache.pulsar.functions.runtime.RuntimeFactory;
import org.apache.pulsar.functions.runtime.RuntimeUtils;
import org.apache.pulsar.functions.secretsproviderconfigurator.SecretsProviderConfigurator;
import org.apache.pulsar.functions.worker.ConnectorsManager;
import org.apache.pulsar.functions.worker.FunctionsManager;
import org.apache.pulsar.functions.worker.WorkerConfig;

/**
 * Kubernetes based function container factory implementation.
 */
@Slf4j
@Data
public class KubernetesRuntimeFactory implements RuntimeFactory {

    static int numRetries = 5;

    static long sleepBetweenRetriesMs = 500;

    private String k8Uri;

    private String jobNamespace;

    private String jobName;

    private String pulsarDockerImageName;

    private Map<String, String> functionDockerImages;

    private String imagePullPolicy;

    private String pulsarRootDir;

    private String configAdminCLI;

    private String pulsarAdminUrl;

    private String pulsarServiceUrl;

    private String pythonDependencyRepository;

    private String pythonExtraDependencyRepository;

    private String extraDependenciesDir;

    private String changeConfigMap;

    private String changeConfigMapNamespace;

    private int percentMemoryPadding;

    private double cpuOverCommitRatio;

    private double memoryOverCommitRatio;

    private Boolean submittingInsidePod;

    private Boolean installUserCodeDependencies;

    private Map<String, String> customLabels;

    private Integer expectedMetricsCollectionInterval;

    private String stateStorageServiceUri;

    private AuthenticationConfig authConfig;

    private String javaInstanceJarFile;

    private String pythonInstanceFile;

    private final String logDirectory = "logs/functions";

    private Resources functionInstanceMinResources;

    private Resources functionInstanceMaxResources;

    private Resources functionInstanceResourceGranularities;

    private boolean functionInstanceResourceChangeInLockStep;

    private boolean authenticationEnabled;

    private Integer grpcPort;

    private Integer metricsPort;

    private String narExtractionDirectory;

    private String functionInstanceClassPath;

    private String downloadDirectory;

    private int gracePeriodSeconds;

    private String kubernetesServiceDomainSuffix;

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private Timer changeConfigMapTimer;

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private AppsV1Api appsClient;

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private CoreV1Api coreClient;

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private SecretsProviderConfigurator secretsProviderConfigurator;

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private Optional<KubernetesFunctionAuthProvider> authProvider;

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private Optional<KubernetesManifestCustomizer> manifestCustomizer;

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private byte[] serverCaBytes;

    @Override
    public boolean externallyManaged() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initialize(WorkerConfig workerConfig, AuthenticationConfig authenticationConfig, SecretsProviderConfigurator secretsProviderConfigurator, ConnectorsManager connectorsManager, FunctionsManager functionsManager, Optional<FunctionAuthProvider> functionAuthProvider, Optional<RuntimeCustomizer> runtimeCustomizer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public KubernetesRuntime createContainer(InstanceConfig instanceConfig, String codePkgUrl, String originalCodeFileName, String transformFunctionPkgUrl, String originalTransformFunctionFileName, Long expectedHealthCheckInterval) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void doAdmissionChecks(Function.FunctionDetails functionDetails) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void setupClient() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static void fetchConfigMap(CoreV1Api coreClient, String changeConfigMap, String changeConfigMapNamespace, KubernetesRuntimeFactory kubernetesRuntimeFactory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static void overRideKubernetesConfig(Map<String, String> data, KubernetesRuntimeFactory kubernetesRuntimeFactory) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void validateMinResourcesRequired(Function.FunctionDetails functionDetails) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void validateMaxResourcesRequired(Function.FunctionDetails functionDetails) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void validateResourcesGranularityAndProportion(Function.FunctionDetails functionDetails) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<KubernetesFunctionAuthProvider> getAuthProvider() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<KubernetesManifestCustomizer> getRuntimeCustomizer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String getOverriddenNamespace(Function.FunctionDetails funcDetails) {
        Optional<KubernetesManifestCustomizer> manifestCustomizer = getRuntimeCustomizer();
        return manifestCustomizer.map(customizer -> customizer.customizeNamespace(funcDetails, jobNamespace)).orElse(jobNamespace);
    }

    private String getOverriddenName(Function.FunctionDetails funcDetails) {
        Optional<KubernetesManifestCustomizer> manifestCustomizer = getRuntimeCustomizer();
        return manifestCustomizer.map(customizer -> customizer.customizeName(funcDetails, jobName)).orElse(jobName);
    }
}
