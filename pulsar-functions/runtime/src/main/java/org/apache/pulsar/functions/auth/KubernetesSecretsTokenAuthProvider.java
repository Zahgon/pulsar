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
package org.apache.pulsar.functions.auth;

import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.pulsar.broker.authentication.AuthenticationProviderToken.getToken;
import com.google.common.annotations.VisibleForTesting;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1PodSpec;
import io.kubernetes.client.openapi.models.V1Secret;
import io.kubernetes.client.openapi.models.V1SecretVolumeSource;
import io.kubernetes.client.openapi.models.V1StatefulSet;
import io.kubernetes.client.openapi.models.V1Volume;
import io.kubernetes.client.openapi.models.V1VolumeMount;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.naming.AuthenticationException;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.functions.instance.AuthenticationConfig;
import org.apache.pulsar.functions.proto.Function;
import org.apache.pulsar.functions.utils.Actions;
import org.apache.pulsar.functions.utils.FunctionCommon;

@Slf4j
public class KubernetesSecretsTokenAuthProvider implements KubernetesFunctionAuthProvider {

    private static final int NUM_RETRIES = 5;

    private static final long SLEEP_BETWEEN_RETRIES_MS = 500;

    private static final String SECRET_NAME = "function-auth";

    private static final String DEFAULT_SECRET_MOUNT_DIR = "/etc/auth";

    private static final String FUNCTION_AUTH_TOKEN = "token";

    private static final String FUNCTION_CA_CERT = "ca.pem";

    private CoreV1Api coreClient;

    private byte[] caBytes;

    private java.util.function.Function<Function.FunctionDetails, String> getNamespaceFromDetails;

    @Override
    public void initialize(CoreV1Api coreClient) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setCaBytes(byte[] caBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setNamespaceProviderFunc(java.util.function.Function<Function.FunctionDetails, String> getNamespaceFromDetails) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String getKubeNamespace(Function.FunctionDetails funcDetails) {
        return getNamespaceFromDetails.apply(funcDetails);
    }

    @Override
    public void configureAuthDataStatefulSet(V1StatefulSet statefulSet, Optional<FunctionAuthData> functionAuthData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void configureAuthenticationConfig(AuthenticationConfig authConfig, Optional<FunctionAuthData> functionAuthData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<FunctionAuthData> cacheAuthData(Function.FunctionDetails funcDetails, AuthenticationDataSource authenticationDataSource) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cleanUpAuthData(Function.FunctionDetails funcDetails, Optional<FunctionAuthData> functionAuthData) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<FunctionAuthData> updateAuthData(Function.FunctionDetails funcDetails, Optional<FunctionAuthData> existingFunctionAuthData, AuthenticationDataSource authenticationDataSource) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    Map<String, byte[]> buildSecretMap(String token) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void upsertSecret(String token, Function.FunctionDetails funcDetails, String secretName) throws InterruptedException {
        String tenant = funcDetails.getTenant();
        String namespace = funcDetails.getNamespace();
        String name = funcDetails.getName();
        String kubeNamespace = getKubeNamespace(funcDetails);
        Actions.Action createAuthSecret = Actions.Action.builder().actionName(String.format("Upsert authentication secret for function %s/%s/%s", tenant, namespace, name)).numRetries(NUM_RETRIES).sleepBetweenInvocationsMs(SLEEP_BETWEEN_RETRIES_MS).supplier(() -> {
            String id = RandomStringUtils.random(5, true, true).toLowerCase();
            V1Secret v1Secret = new V1Secret().metadata(new V1ObjectMeta().name(secretName)).data(buildSecretMap(token));
            try {
                coreClient.createNamespacedSecret(kubeNamespace, v1Secret).execute();
            } catch (ApiException e) {
                if (e.getCode() == HTTP_CONFLICT) {
                    try {
                        coreClient.replaceNamespacedSecret(secretName, kubeNamespace, v1Secret).execute();
                        return Actions.ActionResult.builder().success(true).build();
                    } catch (ApiException e1) {
                        String errorMsg = e.getResponseBody() != null ? e.getResponseBody() : e.getMessage();
                        return Actions.ActionResult.builder().success(false).errorMsg(errorMsg).build();
                    }
                }
                String errorMsg = e.getResponseBody() != null ? e.getResponseBody() : e.getMessage();
                return Actions.ActionResult.builder().success(false).errorMsg(errorMsg).build();
            }
            return Actions.ActionResult.builder().success(true).build();
        }).build();
        AtomicBoolean success = new AtomicBoolean(false);
        Actions.newBuilder().addAction(createAuthSecret.toBuilder().onSuccess(ignore -> success.set(true)).build()).run();
        if (!success.get()) {
            throw new RuntimeException(String.format("Failed to upsert authentication secret for function %s/%s/%s", tenant, namespace, name));
        }
    }

    private String createSecret(String token, Function.FunctionDetails funcDetails) throws ApiException, InterruptedException {
        String kubeNamespace = getKubeNamespace(funcDetails);
        String tenant = funcDetails.getTenant();
        String namespace = funcDetails.getNamespace();
        String name = funcDetails.getName();
        StringBuilder sb = new StringBuilder();
        Actions.Action createAuthSecret = Actions.Action.builder().actionName(String.format("Creating authentication secret for function %s/%s/%s", tenant, namespace, name)).numRetries(NUM_RETRIES).sleepBetweenInvocationsMs(SLEEP_BETWEEN_RETRIES_MS).supplier(() -> {
            String id = RandomStringUtils.random(5, true, true).toLowerCase();
            V1Secret v1Secret = new V1Secret().metadata(new V1ObjectMeta().name(getSecretName(id))).data(buildSecretMap(token));
            try {
                coreClient.createNamespacedSecret(kubeNamespace, v1Secret).execute();
            } catch (ApiException e) {
                // already exists
                if (e.getCode() == HTTP_CONFLICT) {
                    return Actions.ActionResult.builder().errorMsg(String.format("Secret %s already present", id)).success(false).build();
                }
                String errorMsg = e.getResponseBody() != null ? e.getResponseBody() : e.getMessage();
                return Actions.ActionResult.builder().success(false).errorMsg(errorMsg).build();
            }
            sb.append(id.toCharArray());
            return Actions.ActionResult.builder().success(true).build();
        }).build();
        AtomicBoolean success = new AtomicBoolean(false);
        Actions.newBuilder().addAction(createAuthSecret.toBuilder().onSuccess(ignore -> success.set(true)).build()).run();
        if (!success.get()) {
            throw new RuntimeException(String.format("Failed to create authentication secret for function %s/%s/%s", tenant, namespace, name));
        }
        return sb.toString();
    }

    private String getSecretName(String id) {
        return "pf-secret-" + id;
    }
}
