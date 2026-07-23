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
package org.apache.pulsar.proxy.server;

import static java.util.Objects.requireNonNull;
import static org.apache.commons.lang3.StringUtils.isBlank;
import com.google.common.collect.Sets;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.socket.ServerSocketChannel;
import io.netty.channel.socket.SocketChannel;
import io.netty.resolver.dns.DnsAddressResolverGroup;
import io.netty.resolver.dns.DnsNameResolverBuilder;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.Future;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Getter;
import org.apache.pulsar.broker.ServiceConfigurationUtils;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.limiter.ConnectionController;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsServlet;
import org.apache.pulsar.broker.stats.prometheus.PrometheusRawMetricsProvider;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.broker.web.plugin.servlet.AdditionalServlets;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterImpl;
import org.apache.pulsar.common.util.netty.DnsResolverUtil;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.proxy.extensions.ProxyExtensions;
import org.apache.pulsar.proxy.stats.PulsarProxyOpenTelemetry;
import org.apache.pulsar.proxy.stats.TopicStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pulsar proxy service.
 */
public class ProxyService implements Closeable {

    private final ProxyConfiguration proxyConfig;

    private final Authentication proxyClientAuthentication;

    @Getter
    private final DnsAddressResolverGroup dnsAddressResolverGroup;

    @Getter
    private final BrokerProxyValidator brokerProxyValidator;

    private String serviceUrl;

    private String serviceUrlTls;

    private final AuthenticationService authenticationService;

    private AuthorizationService authorizationService;

    private MetadataStoreExtended localMetadataStore;

    private MetadataStoreExtended configMetadataStore;

    private PulsarResources pulsarResources;

    @Getter
    private ProxyExtensions proxyExtensions = null;

    private final EventLoopGroup acceptorGroup;

    private final EventLoopGroup workerGroup;

    private final List<EventLoopGroup> extensionsWorkerGroups = new ArrayList<>();

    private Channel listenChannel;

    private Channel listenChannelTls;

    private final DefaultThreadFactory acceptorThreadFactory = new DefaultThreadFactory("pulsar-proxy-acceptor");

    private final DefaultThreadFactory workersThreadFactory = new DefaultThreadFactory("pulsar-proxy-io");

    private BrokerDiscoveryProvider discoveryProvider;

    protected final AtomicReference<Semaphore> lookupRequestSemaphore;

    @Getter
    protected int proxyLogLevel;

    @Getter
    protected boolean proxyZeroCopyModeEnabled;

    private final ScheduledExecutorService statsExecutor;

    private ScheduledExecutorService sslContextRefresher;

    static final Gauge ACTIVE_CONNECTIONS = Gauge.build("pulsar_proxy_active_connections", "Number of connections currently active in the proxy").create().register();

    static final Counter NEW_CONNECTIONS = Counter.build("pulsar_proxy_new_connections", "Counter of connections being opened in the proxy").create().register();

    static final Counter REJECTED_CONNECTIONS = Counter.build("pulsar_proxy_rejected_connections", "Counter for connections rejected due to throttling").create().register();

    static final Counter OPS_COUNTER = Counter.build("pulsar_proxy_binary_ops", "Counter of proxy operations").create().register();

    static final Counter BYTES_COUNTER = Counter.build("pulsar_proxy_binary_bytes", "Counter of proxy bytes").create().register();

    @Getter
    private final Set<ProxyConnection> clientCnxs;

    @Getter
    private final Map<String, TopicStats> topicStats;

    @Getter
    private AdditionalServlets proxyAdditionalServlets;

    private PrometheusMetricsServlet metricsServlet;

    private List<PrometheusRawMetricsProvider> pendingMetricsProviders;

    @Getter
    private final PulsarProxyOpenTelemetry openTelemetry;

    @Getter
    private final ConnectionController connectionController;

    @Getter
    private final AsyncDualMemoryLimiterImpl maxTopicListInFlightLimiter;

    @Getter
    private final TopicListSizeResultCache topicListSizeResultCache = new TopicListSizeResultCache();

    private boolean gracefulShutdown = true;

    public ProxyService(ProxyConfiguration proxyConfig, AuthenticationService authenticationService, Authentication proxyClientAuthentication) throws Exception {
        requireNonNull(proxyConfig);
        this.proxyConfig = proxyConfig;
        this.clientCnxs = Sets.newConcurrentHashSet();
        this.topicStats = new ConcurrentHashMap<>();
        this.lookupRequestSemaphore = new AtomicReference<>(new Semaphore(proxyConfig.getMaxConcurrentLookupRequests(), false));
        if (proxyConfig.getProxyLogLevel().isPresent()) {
            proxyLogLevel = proxyConfig.getProxyLogLevel().get();
        } else {
            proxyLogLevel = 0;
        }
        this.acceptorGroup = EventLoopUtil.newEventLoopGroup(proxyConfig.getNumAcceptorThreads(), false, acceptorThreadFactory);
        this.workerGroup = EventLoopUtil.newEventLoopGroup(proxyConfig.getNumIOThreads(), false, workersThreadFactory);
        this.authenticationService = authenticationService;
        DnsNameResolverBuilder dnsNameResolverBuilder = new DnsNameResolverBuilder().channelType(EventLoopUtil.getDatagramChannelClass(workerGroup)).socketChannelType(EventLoopUtil.getClientSocketChannelClass(workerGroup), true);
        DnsResolverUtil.applyJdkDnsCacheSettings(dnsNameResolverBuilder);
        dnsAddressResolverGroup = new DnsAddressResolverGroup(dnsNameResolverBuilder);
        brokerProxyValidator = new BrokerProxyValidator(dnsAddressResolverGroup.getResolver(workerGroup.next()), proxyConfig.getBrokerProxyAllowedHostNames(), proxyConfig.getBrokerProxyAllowedIPAddresses(), proxyConfig.getBrokerProxyAllowedTargetPorts());
        // Initialize the message protocol handlers
        proxyExtensions = ProxyExtensions.load(proxyConfig);
        proxyExtensions.initialize(proxyConfig);
        statsExecutor = Executors.newSingleThreadScheduledExecutor(new DefaultThreadFactory("proxy-stats-executor"));
        statsExecutor.schedule(() -> {
            this.clientCnxs.forEach(cnx -> {
                if (cnx.getDirectProxyHandler() != null && cnx.getDirectProxyHandler().getInboundChannelRequestsRate() != null) {
                    cnx.getDirectProxyHandler().getInboundChannelRequestsRate().calculateRate();
                }
            });
            this.topicStats.forEach((topic, stats) -> {
                stats.calculate();
            });
        }, 60, TimeUnit.SECONDS);
        this.proxyAdditionalServlets = AdditionalServlets.load(proxyConfig);
        this.proxyClientAuthentication = proxyClientAuthentication;
        this.connectionController = new ConnectionController.DefaultConnectionController(proxyConfig.getMaxConcurrentInboundConnections(), proxyConfig.getMaxConcurrentInboundConnectionsPerIp());
        this.openTelemetry = new PulsarProxyOpenTelemetry(proxyConfig);
        // Initialize topic list memory limiter
        this.maxTopicListInFlightLimiter = new TopicListMemoryLimiter(CollectorRegistry.defaultRegistry, "pulsar_proxy_", openTelemetry.getMeter(), proxyConfig.getMaxTopicListInFlightHeapMemSizeMB() * 1024L * 1024L, proxyConfig.getMaxTopicListInFlightHeapMemSizePermitsAcquireQueueSize(), proxyConfig.getMaxTopicListInFlightHeapMemSizePermitsAcquireTimeoutMillis(), proxyConfig.getMaxTopicListInFlightDirectMemSizeMB() * 1024L * 1024L, proxyConfig.getMaxTopicListInFlightDirectMemSizePermitsAcquireQueueSize(), proxyConfig.getMaxTopicListInFlightDirectMemSizePermitsAcquireTimeoutMillis());
    }

    public void start() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void createMetricsServlet() {
        this.metricsServlet = new PrometheusMetricsServlet(proxyConfig.getMetricsServletTimeoutMs(), proxyConfig.getClusterName());
        if (pendingMetricsProviders != null) {
            pendingMetricsProviders.forEach(provider -> metricsServlet.addRawMetricsProvider(provider));
            this.pendingMetricsProviders = null;
        }
    }

    // This call is used for starting additional protocol handlers
    public void startProxyExtensions(Map<String, Map<InetSocketAddress, ChannelInitializer<SocketChannel>>> protocolHandlers, ServerBootstrap serverBootstrap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void startProxyExtension(String extensionName, SocketAddress address, ChannelInitializer<SocketChannel> initializer, ServerBootstrap serverBootstrap) throws IOException {
        ServerBootstrap bootstrap;
        boolean useSeparateThreadPool = proxyConfig.isUseSeparateThreadPoolForProxyExtensions();
        if (useSeparateThreadPool) {
            bootstrap = new ServerBootstrap();
            bootstrap.option(ChannelOption.SO_REUSEADDR, true);
            bootstrap.childOption(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);
            bootstrap.childOption(ChannelOption.TCP_NODELAY, true);
            bootstrap.childOption(ChannelOption.RCVBUF_ALLOCATOR, new AdaptiveRecvByteBufAllocator(1024, 16 * 1024, 1 * 1024 * 1024));
            EventLoopUtil.enableTriggeredMode(bootstrap);
            DefaultThreadFactory defaultThreadFactory = new DefaultThreadFactory("pulsar-ext-" + extensionName);
            EventLoopGroup dedicatedWorkerGroup = EventLoopUtil.newEventLoopGroup(proxyConfig.getNumIOThreads(), false, defaultThreadFactory);
            extensionsWorkerGroups.add(dedicatedWorkerGroup);
            bootstrap.channel(EventLoopUtil.getServerSocketChannelClass(dedicatedWorkerGroup));
            bootstrap.group(this.acceptorGroup, dedicatedWorkerGroup);
        } else {
            bootstrap = serverBootstrap.clone();
        }
        bootstrap.childHandler(initializer);
        try {
            bootstrap.bind(address).sync();
        } catch (Exception e) {
            throw new IOException("Failed to bind extension `" + extensionName + "` on " + address, e);
        }
        LOG.info("Successfully bound extension `{}` on {}", extensionName, address);
    }

    public BrokerDiscoveryProvider getDiscoveryProvider() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void close() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeAllConnections() {
        try {
            workerGroup.submit(() -> {
                // Close all the connections
                if (!clientCnxs.isEmpty()) {
                    LOG.info("Closing {} proxy connections, including connections to brokers", clientCnxs.size());
                    for (ProxyConnection clientCnx : clientCnxs) {
                        clientCnx.ctx().close();
                    }
                } else {
                    LOG.info("No proxy connections to close");
                }
            }).sync();
        } catch (InterruptedException e) {
            LOG.info("Closing of connections interrupted");
            Thread.currentThread().interrupt();
        }
    }

    private synchronized void resetMetricsServlet() {
        metricsServlet = null;
    }

    public String getServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getServiceUrlTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ProxyConfiguration getConfiguration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthenticationService getAuthenticationService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthorizationService getAuthorizationService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Semaphore getLookupRequestSemaphore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public EventLoopGroup getWorkerGroup() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Integer> getListenPort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Integer> getListenPortTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MetadataStoreExtended createLocalMetadataStore() throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public MetadataStoreExtended createConfigurationMetadataStore() throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Authentication getProxyClientAuthenticationPlugin() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized PrometheusMetricsServlet getMetricsServlet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void addPrometheusRawMetricsProvider(PrometheusRawMetricsProvider metricsProvider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger LOG = LoggerFactory.getLogger(ProxyService.class);

    protected LookupProxyHandler newLookupProxyHandler(ProxyConnection proxyConnection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Shutdown the event loop.
    // If graceful is true, will wait for the current requests to be completed, up to 15 seconds.
    // Graceful shutdown can be disabled by setting the gracefulShutdown flag to false. This is used in tests
    // to speed up the shutdown process.
    private Future<?> shutdownEventLoop(EventLoopGroup eventLoop) {
        if (gracefulShutdown) {
            return eventLoop.shutdownGracefully();
        } else {
            return eventLoop.shutdownGracefully(0, 0, TimeUnit.SECONDS);
        }
    }

    public boolean isGracefulShutdown() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setGracefulShutdown(boolean gracefulShutdown) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setProxyLogLevel(int proxyLogLevel) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
