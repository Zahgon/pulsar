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
package org.apache.pulsar.client.impl.auth.oauth2;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.net.URL;
import java.time.Duration;
import java.util.Map;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.ClientCredentialsExchangeRequest;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.TokenClient;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.TokenEndpointAuthMethod;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.TokenExchangeException;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.TokenResult;

/**
 * Implementation of OAuth 2.0 Client TLS Authentication flow.
 *
 * @see <a href="https://datatracker.ietf.org/doc/html/rfc8705">RFC 8705 - OAuth 2.0 Mutual-TLS Client Authentication</a>
 */
@Slf4j
class TlsClientAuthFlow extends FlowBase {

    public static final String CONFIG_PARAM_ISSUER_URL = "issuerUrl";

    public static final String CONFIG_PARAM_CLIENT_ID = "clientId";

    public static final String CONFIG_PARAM_AUDIENCE = "audience";

    public static final String CONFIG_PARAM_SCOPE = "scope";

    public static final String CONFIG_PARAM_AUTO_CERT_REFRESH_DURATION = FlowBase.CONFIG_PARAM_AUTO_CERT_REFRESH_DURATION;

    private static final String DEFAULT_CLIENT_ID = "pulsar-client";

    private static final long serialVersionUID = 1L;

    private final String clientId;

    private final String audience;

    private final String scope;

    private transient TokenClient exchanger;

    private boolean initialized = false;

    @Builder
    public TlsClientAuthFlow(URL issuerUrl, String clientId, String certFile, String keyFile, String audience, String scope, Duration connectTimeout, Duration readTimeout, String trustCertsFilePath, String wellKnownMetadataPath, Duration autoCertRefreshDuration) {
        super(issuerUrl, connectTimeout, readTimeout, trustCertsFilePath, certFile, keyFile, autoCertRefreshDuration, wellKnownMetadataPath);
        this.clientId = StringUtils.defaultIfBlank(clientId, DEFAULT_CLIENT_ID);
        this.audience = audience;
        this.scope = scope;
    }

    public static TlsClientAuthFlow fromParameters(Map<String, String> params) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initialize() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TokenResult authenticate() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    String getClientId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
