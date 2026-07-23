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
package org.apache.pulsar.websocket;

import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.common.naming.Constants.WEBSOCKET_DUMMY_ORIGINAL_PRINCIPLE;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.io.Closeable;
import java.io.IOException;
import java.net.MalformedURLException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.servlet.ServletException;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.websocket.service.WebSocketProxyConfiguration;
import org.apache.pulsar.websocket.stats.ProxyStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Socket proxy server which initializes other dependent services and starts server by opening web-socket end-point url.
 */
public class WebSocketService implements Closeable {

    AuthenticationService authenticationService;

    AuthorizationService authorizationService;

    PulsarClient pulsarClient;

    private final ScheduledExecutorService executor;

    private PulsarResources pulsarResources;

    private MetadataStoreExtended configMetadataStore;

    private ServiceConfiguration config;

    @Getter
    private Optional<CryptoKeyReader> cryptoKeyReader = Optional.empty();

    private ClusterData localCluster;

    private final Map<String, Set<ProducerHandler>> topicProducerMap = new ConcurrentHashMap<>();

    private final Map<String, Set<ConsumerHandler>> topicConsumerMap = new ConcurrentHashMap<>();

    private final Map<String, Set<ReaderHandler>> topicReaderMap = new ConcurrentHashMap<>();

    private final ProxyStats proxyStats;

    public WebSocketService(WebSocketProxyConfiguration config) {
        this(createClusterData(config), PulsarConfigurationLoader.convertFrom(config));
    }

    public WebSocketService(ClusterData localCluster, ServiceConfiguration config) {
        this.config = config;
        this.executor = Executors.newScheduledThreadPool(config.getWebSocketNumServiceThreads(), new DefaultThreadFactory("pulsar-websocket"));
        this.localCluster = localCluster;
        this.proxyStats = new ProxyStats(this);
    }

    public void start() throws PulsarServerException, PulsarClientException, MalformedURLException, ServletException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MetadataStoreExtended createConfigMetadataStore(String serverUrls, int sessionTimeoutMs, boolean isAllowReadOnlyOperations) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthenticationService getAuthenticationService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthorizationService getAuthorizationService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized PulsarClient getPulsarClient() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void setLocalCluster(ClusterData clusterData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private PulsarClient createClientInstance(ClusterData clusterData) throws IOException {
        ClientBuilder clientBuilder = //
        PulsarClient.builder().memoryLimit(SizeUnit.MEGA_BYTES.toBytes(config.getWebSocketPulsarClientMemoryLimitInMB()), SizeUnit.BYTES).statsInterval(0, //
        TimeUnit.SECONDS).enableTls(//
        config.isTlsEnabled()).allowTlsInsecureConnection(//
        config.isTlsAllowInsecureConnection()).enableTlsHostnameVerification(config.isTlsHostnameVerificationEnabled()).tlsTrustCertsFilePath(//
        config.getBrokerClientTrustCertsFilePath()).ioThreads(//
        config.getWebSocketNumIoThreads()).connectionsPerBroker(config.getWebSocketConnectionsPerBroker());
        if (clientBuilder instanceof ClientBuilderImpl) {
            ((ClientBuilderImpl) clientBuilder).originalPrincipal(WEBSOCKET_DUMMY_ORIGINAL_PRINCIPLE);
        }
        // Apply all arbitrary configuration. This must be called before setting any fields annotated as
        // @Secret on the ClientConfigurationData object because of the way they are serialized.
        // See https://github.com/apache/pulsar/issues/8509 for more information.
        clientBuilder.loadConf(PropertiesUtils.filterAndMapProperties(config.getProperties(), "brokerClient_"));
        // Disabled auto release useless connection.
        clientBuilder.connectionMaxIdleSeconds(-1);
        if (isNotBlank(config.getBrokerClientAuthenticationPlugin()) && isNotBlank(config.getBrokerClientAuthenticationParameters())) {
            clientBuilder.authentication(config.getBrokerClientAuthenticationPlugin(), config.getBrokerClientAuthenticationParameters());
        }
        if (config.isBrokerClientTlsEnabled()) {
            if (isNotBlank(clusterData.getBrokerServiceUrlTls())) {
                clientBuilder.serviceUrl(clusterData.getBrokerServiceUrlTls());
            } else if (isNotBlank(clusterData.getServiceUrlTls())) {
                clientBuilder.serviceUrl(clusterData.getServiceUrlTls());
            }
        } else if (isNotBlank(clusterData.getBrokerServiceUrl())) {
            clientBuilder.serviceUrl(clusterData.getBrokerServiceUrl());
        } else {
            clientBuilder.serviceUrl(clusterData.getServiceUrl());
        }
        return clientBuilder.build();
    }

    private static ClusterData createClusterData(WebSocketProxyConfiguration config) {
        if (isNotBlank(config.getBrokerServiceUrl()) || isNotBlank(config.getBrokerServiceUrlTls())) {
            return ClusterData.builder().serviceUrl(config.getServiceUrl()).serviceUrlTls(config.getServiceUrlTls()).brokerServiceUrl(config.getBrokerServiceUrl()).brokerServiceUrlTls(config.getBrokerServiceUrlTls()).build();
        } else if (isNotBlank(config.getServiceUrl()) || isNotBlank(config.getServiceUrlTls())) {
            return ClusterData.builder().serviceUrl(config.getServiceUrl()).serviceUrlTls(config.getServiceUrlTls()).build();
        } else {
            return null;
        }
    }

    private ClusterData retrieveClusterData() throws PulsarServerException {
        if (pulsarResources == null) {
            throw new PulsarServerException("Failed to retrieve Cluster data due to empty ConfigurationStoreServers");
        }
        try {
            return localCluster = pulsarResources.getClusterResources().getCluster(config.getClusterName()).orElseThrow(() -> new NotFoundException("Cluster " + config.getClusterName()));
        } catch (Exception e) {
            throw new PulsarServerException(e);
        }
    }

    public ProxyStats getProxyStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ScheduledExecutorService getExecutor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isAuthenticationEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isAuthorizationEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean addProducer(ProducerHandler producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, Set<ProducerHandler>> getProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean removeProducer(ProducerHandler producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean addConsumer(ConsumerHandler consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, Set<ConsumerHandler>> getConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean removeConsumer(ConsumerHandler consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean addReader(ReaderHandler reader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, Set<ReaderHandler>> getReaders() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean removeReader(ReaderHandler reader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ServiceConfiguration getConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(WebSocketService.class);
}
