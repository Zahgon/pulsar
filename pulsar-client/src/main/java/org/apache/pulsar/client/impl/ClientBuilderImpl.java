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
package org.apache.pulsar.client.impl;

import static com.google.common.base.Preconditions.checkArgument;
import io.opentelemetry.api.OpenTelemetry;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.ProxyProtocol;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.UnsupportedAuthenticationException;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.api.ServiceUrlProvider;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.impl.auth.AuthenticationDisabled;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConfigurationDataUtils;
import org.apache.pulsar.common.tls.InetAddressUtils;
import org.apache.pulsar.common.util.DefaultPulsarSslFactory;

public class ClientBuilderImpl implements ClientBuilder {

    private static final long serialVersionUID = 1L;

    ClientConfigurationData conf;

    private transient PulsarClientSharedResourcesImpl sharedResources;

    public ClientBuilderImpl() {
        this(new ClientConfigurationData());
    }

    public ClientBuilderImpl(ClientConfigurationData conf) {
        this.conf = conf;
    }

    @Override
    public PulsarClient build() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder loadConf(Map<String, Object> config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder serviceUrl(String serviceUrl) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder serviceUrlProvider(ServiceUrlProvider serviceUrlProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder serviceUrlQuarantineInitDuration(long serviceUrlQuarantineInitDuration, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder serviceUrlQuarantineMaxDuration(long serviceUrlQuarantineMaxDuration, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder listenerName(String listenerName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder connectionMaxIdleSeconds(int connectionMaxIdleSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder authentication(Authentication authentication) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder openTelemetry(OpenTelemetry openTelemetry) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder enableTracing(boolean tracingEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder authentication(String authPluginClassName, String authParamsString) throws UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder authentication(String authPluginClassName, Map<String, String> authParams) throws UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ClientBuilderImpl originalPrincipal(String originalPrincipal) {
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
    public ClientBuilder operationTimeout(int operationTimeout, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder lookupTimeout(int lookupTimeout, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder ioThreads(int numIoThreads) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder listenerThreads(int numListenerThreads) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder connectionsPerBroker(int connectionsPerBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder enableTcpNoDelay(boolean useTcpNoDelay) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder enableTls(boolean useTls) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsKeyFilePath(String tlsKeyFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsCertificateFilePath(String tlsCertificateFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder enableTlsHostnameVerification(boolean enableTlsHostnameVerification) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsTrustCertsFilePath(String tlsTrustCertsFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder allowTlsInsecureConnection(boolean tlsAllowInsecureConnection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder useKeyStoreTls(boolean useKeyStoreTls) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder sslProvider(String sslProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsKeyStoreType(String tlsKeyStoreType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsKeyStorePath(String tlsTrustStorePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsKeyStorePassword(String tlsKeyStorePassword) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsTrustStoreType(String tlsTrustStoreType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsTrustStorePath(String tlsTrustStorePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsTrustStorePassword(String tlsTrustStorePassword) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsCiphers(Set<String> tlsCiphers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder tlsProtocols(Set<String> tlsProtocols) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder statsInterval(long statsInterval, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder maxConcurrentLookupRequests(int concurrentLookupRequests) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder maxLookupRequests(int maxLookupRequests) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder maxLookupRedirects(int maxLookupRedirects) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder maxNumberOfRejectedRequestPerConnection(int maxNumberOfRejectedRequestPerConnection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder keepAliveInterval(int keepAliveInterval, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder connectionTimeout(int duration, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder startingBackoffInterval(long duration, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder maxBackoffInterval(long duration, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder enableBusyWait(boolean enableBusyWait) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ClientConfigurationData getClientConfigurationData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder memoryLimit(long memoryLimit, SizeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder clock(Clock clock) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder proxyServiceUrl(String proxyServiceUrl, ProxyProtocol proxyProtocol) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder enableTransaction(boolean enableTransaction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder dnsLookupBind(String address, int port) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder dnsServerAddresses(List<InetSocketAddress> addresses) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder socks5ProxyAddress(InetSocketAddress socks5ProxyAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder socks5ProxyUsername(String socks5ProxyUsername) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder socks5ProxyPassword(String socks5ProxyPassword) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder sslFactoryPlugin(String sslFactoryPlugin) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder sslFactoryPluginParams(String sslFactoryPluginParams) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder autoCertRefreshSeconds(int autoCertRefreshSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder description(String description) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder sharedResources(PulsarClientSharedResources sharedResources) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClientBuilder lookupProperties(Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
