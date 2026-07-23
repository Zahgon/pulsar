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

import java.net.URL;
import java.time.Duration;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.DefaultMetadataResolver;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.TokenEndpointAuthMethod;

/**
 * Factory class that allows to create {@link Authentication} instances
 * for OAuth 2.0 authentication methods.
 *
 * <p>Use {@link #clientCredentialsBuilder()} to build an {@link Authentication} object
 * for the client credentials flow, with optional early token refresh support.
 */
public final class AuthenticationFactoryOAuth2 {

    /**
     * Authenticate with client credentials.
     *
     * @param issuerUrl      the issuer URL
     * @param credentialsUrl the credentials URL
     * @param audience       An optional field. The audience identifier used by some Identity Providers, like Auth0.
     * @return an Authentication object
     * @deprecated use {@link #clientCredentialsBuilder()}, instead.
     */
    @Deprecated
    public static Authentication clientCredentials(URL issuerUrl, URL credentialsUrl, String audience) {
        return clientCredentials(issuerUrl, credentialsUrl, audience, null);
    }

    /**
     * Authenticate with client credentials.
     *
     * @param issuerUrl      the issuer URL
     * @param credentialsUrl the credentials URL
     * @param audience       An optional field. The audience identifier used by some Identity Providers, like Auth0.
     * @param scope          An optional field. The value of the scope parameter is expressed as a list of
     *                       space-delimited,
     *                       case-sensitive strings. The strings are defined by the authorization server.
     *                       If the value contains multiple space-delimited strings, their order does not matter,
     *                       and each string adds an additional access range to the requested scope.
     *                       From here: https://datatracker.ietf.org/doc/html/rfc6749#section-4.4.2
     * @return an Authentication object
     * @deprecated use {@link #clientCredentialsBuilder()}, instead.
     */
    @Deprecated
    public static Authentication clientCredentials(URL issuerUrl, URL credentialsUrl, String audience, String scope) {
        return clientCredentialsBuilder().issuerUrl(issuerUrl).credentialsUrl(credentialsUrl).audience(audience).scope(scope).build();
    }

    public static ClientCredentialsBuilder clientCredentialsBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ClientCredentialsBuilder clientCredentialsWithStandardAuthzServerBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class ClientCredentialsBuilder {

        private URL issuerUrl;

        private URL credentialsUrl;

        private TokenEndpointAuthMethod tokenEndpointAuthMethod = TokenEndpointAuthMethod.CLIENT_SECRET_POST;

        private String clientId;

        private String tlsCertFile;

        private String tlsKeyFile;

        private String audience;

        private String scope;

        private Duration connectTimeout;

        private Duration readTimeout;

        private String trustCertsFilePath;

        private String wellKnownMetadataPath;

        private Duration autoCertRefreshDuration;

        private double earlyTokenRefreshPercent = AuthenticationOAuth2.EARLY_TOKEN_REFRESH_PERCENT_DEFAULT;

        private ScheduledExecutorService scheduler;

        private ClientCredentialsBuilder() {
        }

        public ClientCredentialsBuilder tokenEndpointAuthMethod(TokenEndpointAuthMethod tokenEndpointAuthMethod) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder issuerUrl(URL issuerUrl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder credentialsUrl(URL credentialsUrl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder tlsCertFile(String tlsCertFile) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder tlsKeyFile(String tlsKeyFile) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder clientId(String clientId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder audience(String audience) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder autoCertRefreshDuration(Duration autoCertRefreshDuration) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder scope(String scope) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder connectTimeout(Duration connectTimeout) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder readTimeout(Duration readTimeout) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder trustCertsFilePath(String trustCertsFilePath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder wellKnownMetadataPath(String wellKnownMetadataPath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder earlyTokenRefreshPercent(double earlyTokenRefreshPercent) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClientCredentialsBuilder scheduler(ScheduledExecutorService scheduler) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Authentication build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
