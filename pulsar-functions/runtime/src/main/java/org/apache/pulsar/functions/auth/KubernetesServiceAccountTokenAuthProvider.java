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

import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1Container;
import io.kubernetes.client.openapi.models.V1KeyToPath;
import io.kubernetes.client.openapi.models.V1PodSpec;
import io.kubernetes.client.openapi.models.V1ProjectedVolumeSource;
import io.kubernetes.client.openapi.models.V1SecretVolumeSource;
import io.kubernetes.client.openapi.models.V1ServiceAccountTokenProjection;
import io.kubernetes.client.openapi.models.V1StatefulSet;
import io.kubernetes.client.openapi.models.V1Volume;
import io.kubernetes.client.openapi.models.V1VolumeMount;
import io.kubernetes.client.openapi.models.V1VolumeProjection;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Optional;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.functions.instance.AuthenticationConfig;
import org.apache.pulsar.functions.proto.Function;
import org.eclipse.jetty.util.StringUtil;

/**
 * Kubernetes Function Authentication Provider that adds Service Account Token Projection to a function pod's container
 * definition. This token can be used to authenticate the function instance with the broker and the function worker via
 * OpenId Connect when each server is configured to trust the kubernetes issuer. See docs for additional details.
 * Relevant settings:
 * <p>
 *     brokerClientTrustCertsSecretName: The Kubernetes secret containing the broker's trust certs. If it is not set,
 *     the function will not use a custom trust store. The secret must already exist in each function's target
 *     namespace. The secret must contain a key named `ca.crt` with the trust certs. Only the ca.crt will be mounted.
 * </p>
 * <p>
 *     serviceAccountTokenExpirationSeconds: The expiration for the token created by the
 *     {@link KubernetesServiceAccountTokenAuthProvider}. The default value is 3600 seconds.
 * </p>
 * <p>
 *     serviceAccountTokenAudience: The audience for the token created by the
 *     {@link KubernetesServiceAccountTokenAuthProvider}.
 * </p>
 * Note: the pod inherits the namespace's default service account.
 */
public class KubernetesServiceAccountTokenAuthProvider implements KubernetesFunctionAuthProvider {

    private static final String BROKER_CLIENT_TRUST_CERTS_SECRET_NAME = "brokerClientTrustCertsSecretName";

    private static final String SERVICE_ACCOUNT_TOKEN_EXPIRATION_SECONDS = "serviceAccountTokenExpirationSeconds";

    private static final String SERVICE_ACCOUNT_TOKEN_AUDIENCE = "serviceAccountTokenAudience";

    private static final String SERVICE_ACCOUNT_VOLUME_NAME = "service-account-token";

    private static final String TRUST_CERT_VOLUME_NAME = "ca-cert";

    private static final String DEFAULT_MOUNT_DIR = "/etc/auth";

    private static final String FUNCTION_AUTH_TOKEN = "token";

    private static final String FUNCTION_CA_CERT = "ca.crt";

    private static final String DEFAULT_CERT_PATH = DEFAULT_MOUNT_DIR + "/" + FUNCTION_CA_CERT;

    private String brokerTrustCertsSecretName;

    private long serviceAccountTokenExpirationSeconds;

    private String serviceAccountTokenAudience;

    @Override
    public void initialize(CoreV1Api coreClient, byte[] caBytes, java.util.function.Function<Function.FunctionDetails, String> namespaceCustomizerFunc, Map<String, Object> config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void configureAuthenticationConfig(AuthenticationConfig authConfig, Optional<FunctionAuthData> functionAuthData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<FunctionAuthData> cacheAuthData(Function.FunctionDetails funcDetails, AuthenticationDataSource authenticationDataSource) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<FunctionAuthData> updateAuthData(Function.FunctionDetails funcDetails, Optional<FunctionAuthData> existingFunctionAuthData, AuthenticationDataSource authenticationDataSource) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cleanUpAuthData(Function.FunctionDetails funcDetails, Optional<FunctionAuthData> functionAuthData) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initialize(CoreV1Api coreClient) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void configureAuthDataStatefulSet(V1StatefulSet statefulSet, Optional<FunctionAuthData> functionAuthData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private V1Volume createServiceAccountVolume() {
        V1ProjectedVolumeSource projectedVolumeSource = new V1ProjectedVolumeSource();
        V1VolumeProjection volumeProjection = new V1VolumeProjection();
        volumeProjection.serviceAccountToken(new V1ServiceAccountTokenProjection().audience(serviceAccountTokenAudience).expirationSeconds(serviceAccountTokenExpirationSeconds).path(FUNCTION_AUTH_TOKEN));
        projectedVolumeSource.addSourcesItem(volumeProjection);
        return new V1Volume().name(SERVICE_ACCOUNT_VOLUME_NAME).projected(projectedVolumeSource);
    }

    private V1Volume createTrustCertVolume() {
        return new V1Volume().name(TRUST_CERT_VOLUME_NAME).secret(new V1SecretVolumeSource().secretName(brokerTrustCertsSecretName).addItemsItem(new V1KeyToPath().key(FUNCTION_CA_CERT).path(FUNCTION_CA_CERT)));
    }

    private void addVolumeMountsToContainer(V1Container container) {
        container.addVolumeMountsItem(new V1VolumeMount().name(SERVICE_ACCOUNT_VOLUME_NAME).mountPath(DEFAULT_MOUNT_DIR).readOnly(true));
        if (StringUtil.isNotBlank(brokerTrustCertsSecretName)) {
            container.addVolumeMountsItem(new V1VolumeMount().name(TRUST_CERT_VOLUME_NAME).mountPath(DEFAULT_MOUNT_DIR).readOnly(true));
        }
    }
}
