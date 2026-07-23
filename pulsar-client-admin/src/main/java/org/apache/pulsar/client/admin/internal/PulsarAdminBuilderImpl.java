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
package org.apache.pulsar.client.admin.internal;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.UnsupportedAuthenticationException;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.impl.PulsarClientSharedResourcesImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConfigurationDataUtils;

public class PulsarAdminBuilderImpl implements PulsarAdminBuilder {

    @Getter
    protected ClientConfigurationData conf;

    private ClassLoader clientBuilderClassLoader = null;

    private boolean acceptGzipCompression = true;

    private transient PulsarClientSharedResourcesImpl sharedResources;

    @Override
    public PulsarAdmin build() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarAdminBuilderImpl() {
        this.conf = new ClientConfigurationData();
        this.conf.setConnectionsPerBroker(16);
    }

    private PulsarAdminBuilderImpl(ClientConfigurationData conf) {
        this.conf = conf;
    }

    @Override
    public PulsarAdminBuilder clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder loadConf(Map<String, Object> config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder serviceHttpUrl(String serviceHttpUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder authentication(Authentication authentication) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder authentication(String authPluginClassName, Map<String, String> authParams) throws UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder authentication(String authPluginClassName, String authParamsString) throws UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void setAuthenticationFromPropsIfAvailable(ClientConfigurationData clientConfig) {
        String authPluginClass = clientConfig.getAuthPluginClassName();
        String authParams = clientConfig.getAuthParams();
        Map<String, String> authParamMap = clientConfig.getAuthParamMap();
        if (StringUtils.isBlank(authPluginClass) || (StringUtils.isBlank(authParams) && authParamMap == null)) {
            return;
        }
        try {
            if (StringUtils.isNotBlank(authParams)) {
                authentication(authPluginClass, authParams);
            } else if (authParamMap != null) {
                authentication(authPluginClass, authParamMap);
            }
        } catch (UnsupportedAuthenticationException ex) {
            throw new RuntimeException("Failed to create authentication: " + ex.getMessage(), ex);
        }
    }

    @Override
    public PulsarAdminBuilder tlsKeyFilePath(String tlsKeyFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsCertificateFilePath(String tlsCertificateFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsTrustCertsFilePath(String tlsTrustCertsFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder allowTlsInsecureConnection(boolean allowTlsInsecureConnection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder enableTlsHostnameVerification(boolean enableTlsHostnameVerification) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder useKeyStoreTls(boolean useKeyStoreTls) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder sslProvider(String sslProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsKeyStoreType(String tlsKeyStoreType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsKeyStorePath(String tlsTrustStorePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsKeyStorePassword(String tlsKeyStorePassword) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsTrustStoreType(String tlsTrustStoreType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsTrustStorePath(String tlsTrustStorePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsTrustStorePassword(String tlsTrustStorePassword) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsCiphers(Set<String> tlsCiphers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder sslFactoryPlugin(String sslFactoryPlugin) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder sslFactoryPluginParams(String sslFactoryPluginParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder tlsProtocols(Set<String> tlsProtocols) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder connectionTimeout(int connectionTimeout, TimeUnit connectionTimeoutUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder readTimeout(int readTimeout, TimeUnit readTimeoutUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder requestTimeout(int requestTimeout, TimeUnit requestTimeoutUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder autoCertRefreshTime(int autoCertRefreshTime, TimeUnit autoCertRefreshTimeUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder setContextClassLoader(ClassLoader clientBuilderClassLoader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder acceptGzipCompression(boolean acceptGzipCompression) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder maxConnectionsPerHost(int maxConnectionsPerHost) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder connectionMaxIdleSeconds(int connectionMaxIdleSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder description(String description) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarAdminBuilder sharedResources(PulsarClientSharedResources sharedResources) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
