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

import static org.apache.pulsar.client.util.MathUtils.signSafeMod;
import static org.apache.pulsar.common.util.netty.ChannelFutures.toCompletableFuture;
import com.google.common.annotations.VisibleForTesting;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelException;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.resolver.AddressResolver;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ScheduledFuture;
import io.opentelemetry.api.common.Attributes;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.InvalidServiceURL;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.metrics.Counter;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.Unit;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ConnectionPool implements AutoCloseable {

    public static final int IDLE_DETECTION_INTERVAL_SECONDS_MIN = 15;

    protected final ConcurrentMap<Key, CompletableFuture<ClientCnx>> pool;

    private final Bootstrap bootstrap;

    private final PulsarChannelInitializer channelInitializerHandler;

    private final ClientConfigurationData clientConfig;

    private final EventLoopGroup eventLoopGroup;

    private final int maxConnectionsPerHosts;

    private final boolean isSniProxy;

    protected final AddressResolver<InetSocketAddress> addressResolver;

    private DnsResolverGroupImpl dnsResolverGroup;

    private final boolean shouldCloseDnsResolver;

    /**
     * Maximum idle time, released if exceeded. *
     */
    @VisibleForTesting
    int connectionMaxIdleSeconds;

    /**
     * How often to check for idle connections. *
     */
    private int idleDetectionIntervalSeconds;

    /**
     * Do you want to automatically clean up unused connections. *
     */
    private boolean autoReleaseIdleConnectionsEnabled;

    /**
     * Async release useless connections task. *
     */
    private ScheduledFuture asyncReleaseUselessConnectionsTask;

    private final Counter connectionsTcpFailureCounter;

    private final Counter connectionsHandshakeFailureCounter;

    @Value
    private static class Key {

        InetSocketAddress logicalAddress;

        InetSocketAddress physicalAddress;

        int randomKey;
    }

    public ConnectionPool(InstrumentProvider instrumentProvider, ClientConfigurationData conf, EventLoopGroup eventLoopGroup, ScheduledExecutorService scheduledExecutorService) throws PulsarClientException {
        this(instrumentProvider, conf, eventLoopGroup, null, scheduledExecutorService);
    }

    public ConnectionPool(InstrumentProvider instrumentProvider, ClientConfigurationData conf, EventLoopGroup eventLoopGroup, Supplier<ClientCnx> clientCnxSupplier, ScheduledExecutorService scheduledExecutorService) throws PulsarClientException {
        this(instrumentProvider, conf, eventLoopGroup, clientCnxSupplier, Optional.empty(), scheduledExecutorService);
    }

    @Builder(builderClassName = "ConnectionPoolBuilder")
    public ConnectionPool(@NonNull InstrumentProvider instrumentProvider, @NonNull ClientConfigurationData conf, @NonNull EventLoopGroup eventLoopGroup, Supplier<ClientCnx> clientCnxSupplier, @NonNull Optional<Supplier<AddressResolver<InetSocketAddress>>> addressResolverSupplier, ScheduledExecutorService scheduledExecutorService) throws PulsarClientException {
        if (clientCnxSupplier == null) {
            clientCnxSupplier = () -> new ClientCnx(instrumentProvider, conf, eventLoopGroup);
        }
        this.eventLoopGroup = eventLoopGroup;
        this.clientConfig = conf;
        this.maxConnectionsPerHosts = conf.getConnectionsPerBroker();
        boolean sniProxyExpected = clientConfig.getProxyProtocol() != null && StringUtils.isNotBlank(clientConfig.getProxyServiceUrl());
        this.isSniProxy = clientConfig.isUseTls() && sniProxyExpected;
        if (!this.isSniProxy && sniProxyExpected) {
            log.warn("Disabling SNI proxy because tls is not enabled");
        }
        pool = new ConcurrentHashMap<>();
        bootstrap = new Bootstrap();
        bootstrap.group(eventLoopGroup);
        bootstrap.channel(EventLoopUtil.getClientSocketChannelClass(eventLoopGroup));
        bootstrap.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, conf.getConnectionTimeoutMs());
        bootstrap.option(ChannelOption.TCP_NODELAY, conf.isUseTcpNoDelay());
        bootstrap.option(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);
        try {
            channelInitializerHandler = new PulsarChannelInitializer(conf, clientCnxSupplier, scheduledExecutorService);
            bootstrap.handler(channelInitializerHandler);
        } catch (Exception e) {
            log.error("Failed to create channel initializer");
            throw new PulsarClientException(e);
        }
        this.shouldCloseDnsResolver = !addressResolverSupplier.isPresent();
        this.addressResolver = addressResolverSupplier.orElseGet(() -> createAddressResolver(conf, eventLoopGroup)).get();
        // Auto release useless connections. see: https://github.com/apache/pulsar/issues/15516.
        this.connectionMaxIdleSeconds = conf.getConnectionMaxIdleSeconds();
        this.autoReleaseIdleConnectionsEnabled = connectionMaxIdleSeconds > 0;
        if (autoReleaseIdleConnectionsEnabled) {
            // Start async task for release useless connections.
            this.idleDetectionIntervalSeconds = connectionMaxIdleSeconds;
            if (this.idleDetectionIntervalSeconds < IDLE_DETECTION_INTERVAL_SECONDS_MIN) {
                log.warn("Connection idle detect interval seconds default same as max idle seconds, but max idle" + " seconds less than " + IDLE_DETECTION_INTERVAL_SECONDS_MIN + ", to avoid checking" + " connection status too much, use default value : " + IDLE_DETECTION_INTERVAL_SECONDS_MIN);
                this.idleDetectionIntervalSeconds = IDLE_DETECTION_INTERVAL_SECONDS_MIN;
            }
            asyncReleaseUselessConnectionsTask = eventLoopGroup.scheduleWithFixedDelay(() -> {
                try {
                    doMarkAndReleaseUselessConnections();
                } catch (Exception e) {
                    log.error("Auto release useless connections failure.", e);
                }
            }, idleDetectionIntervalSeconds, idleDetectionIntervalSeconds, TimeUnit.SECONDS);
        }
        connectionsTcpFailureCounter = instrumentProvider.newCounter("pulsar.client.connection.failed", Unit.Connections, "The number of failed connection attempts", null, Attributes.builder().put("pulsar.failure.type", "tcp-failed").build());
        connectionsHandshakeFailureCounter = instrumentProvider.newCounter("pulsar.client.connection.failed", Unit.Connections, "The number of failed connection attempts", null, Attributes.builder().put("pulsar.failure.type", "handshake").build());
    }

    private Supplier<AddressResolver<InetSocketAddress>> createAddressResolver(ClientConfigurationData conf, EventLoopGroup eventLoopGroup) {
        if (dnsResolverGroup == null) {
            dnsResolverGroup = new DnsResolverGroupImpl(conf);
        }
        return () -> dnsResolverGroup.createAddressResolver(eventLoopGroup);
    }

    private static final Random random = new Random();

    public int genRandomKeyToSelectCon() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ClientCnx> getConnection(final ServiceNameResolver serviceNameResolver) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ClientCnx> getConnection(final InetSocketAddress address) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void closeAllConnections() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ClientCnx> getConnection(InetSocketAddress logicalAddress, InetSocketAddress physicalAddress, final int randomKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<ClientCnx> createConnection(Key key) {
        if (log.isDebugEnabled()) {
            log.debug("Connection for {} not found in cache", key.logicalAddress);
        }
        final CompletableFuture<ClientCnx> cnxFuture = new CompletableFuture<>();
        // Trigger async connect to broker
        createConnection(key.logicalAddress, key.physicalAddress).thenAccept(channel -> {
            log.info("[{}] Connected to server", channel);
            channel.closeFuture().addListener(v -> {
                // Remove connection from pool when it gets closed
                if (log.isDebugEnabled()) {
                    log.debug("Removing closed connection from pool: {}", v);
                }
                pool.remove(key, cnxFuture);
            });
            // We are connected to broker, but need to wait until the connect/connected handshake is
            // complete
            final ClientCnx cnx = (ClientCnx) channel.pipeline().get("handler");
            if (!channel.isActive() || cnx == null) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Connection was already closed by the time we got notified", channel);
                }
                cnxFuture.completeExceptionally(new ChannelException("Connection already closed"));
                return;
            }
            cnx.connectionFuture().thenRun(() -> {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Connection handshake completed", cnx.channel());
                }
                cnxFuture.complete(cnx);
            }).exceptionally(exception -> {
                connectionsHandshakeFailureCounter.increment();
                log.warn("[{}] Connection handshake failed: {}", cnx.channel(), exception.getMessage());
                cnxFuture.completeExceptionally(exception);
                // this cleanupConnection may happen before that the
                // CompletableFuture is cached into the "pool" map,
                // it is not enough to clean it here, we need to clean it
                // in the "pool" map when the CompletableFuture is cached
                pool.remove(key, cnxFuture);
                cnx.ctx().close();
                return null;
            });
        }).exceptionally(exception -> {
            connectionsTcpFailureCounter.increment();
            eventLoopGroup.execute(() -> {
                log.warn("Failed to open connection to {} : {}", key.physicalAddress, exception.getMessage());
                pool.remove(key, cnxFuture);
                cnxFuture.completeExceptionally(new PulsarClientException(exception));
            });
            return null;
        });
        return cnxFuture;
    }

    /**
     * Resolve DNS asynchronously and attempt to connect to any IP address returned by DNS server.
     */
    private CompletableFuture<Channel> createConnection(InetSocketAddress logicalAddress, InetSocketAddress unresolvedPhysicalAddress) {
        CompletableFuture<List<InetSocketAddress>> resolvedAddress;
        try {
            if (isSniProxy) {
                URI proxyURI = new URI(clientConfig.getProxyServiceUrl());
                resolvedAddress = resolveName(InetSocketAddress.createUnresolved(proxyURI.getHost(), proxyURI.getPort()));
            } else {
                resolvedAddress = resolveName(unresolvedPhysicalAddress);
            }
            return resolvedAddress.thenCompose(inetAddresses -> connectToResolvedAddresses(logicalAddress, unresolvedPhysicalAddress, inetAddresses.iterator(), isSniProxy ? unresolvedPhysicalAddress : null));
        } catch (URISyntaxException e) {
            log.error("Invalid Proxy url {}", clientConfig.getProxyServiceUrl(), e);
            return FutureUtil.failedFuture(new InvalidServiceURL("Invalid url " + clientConfig.getProxyServiceUrl(), e));
        }
    }

    /**
     * Try to connect to a sequence of IP addresses until a successful connection can be made, or fail if no
     * address is working.
     */
    private CompletableFuture<Channel> connectToResolvedAddresses(InetSocketAddress logicalAddress, InetSocketAddress unresolvedPhysicalAddress, Iterator<InetSocketAddress> resolvedPhysicalAddress, InetSocketAddress sniHost) {
        CompletableFuture<Channel> future = new CompletableFuture<>();
        // Successfully connected to server
        connectToAddress(logicalAddress, resolvedPhysicalAddress.next(), unresolvedPhysicalAddress, sniHost).thenAccept(future::complete).exceptionally(exception -> {
            if (resolvedPhysicalAddress.hasNext()) {
                // Try next IP address
                connectToResolvedAddresses(logicalAddress, unresolvedPhysicalAddress, resolvedPhysicalAddress, sniHost).thenAccept(future::complete).exceptionally(ex -> {
                    // This is already unwinding the recursive call
                    future.completeExceptionally(ex);
                    return null;
                });
            } else {
                // Failed to connect to any IP address
                future.completeExceptionally(exception);
            }
            return null;
        });
        return future;
    }

    CompletableFuture<List<InetSocketAddress>> resolveName(InetSocketAddress unresolvedAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Attempt to establish a TCP connection to an already resolved single IP address.
     */
    private CompletableFuture<Channel> connectToAddress(InetSocketAddress logicalAddress, InetSocketAddress physicalAddress, InetSocketAddress unresolvedPhysicalAddress, InetSocketAddress sniHost) {
        if (clientConfig.isUseTls()) {
            return toCompletableFuture(bootstrap.register()).thenCompose(channel -> channelInitializerHandler.initTls(channel, sniHost != null ? sniHost : physicalAddress)).thenCompose(channelInitializerHandler::initSocks5IfConfig).thenCompose(ch -> channelInitializerHandler.initializeClientCnx(ch, logicalAddress, unresolvedPhysicalAddress)).thenCompose(channel -> connectToPhysicalAddress(channel, physicalAddress));
        } else {
            return toCompletableFuture(bootstrap.register()).thenCompose(channelInitializerHandler::initSocks5IfConfig).thenCompose(ch -> channelInitializerHandler.initializeClientCnx(ch, logicalAddress, unresolvedPhysicalAddress)).thenCompose(channel -> connectToPhysicalAddress(channel, physicalAddress));
        }
    }

    protected CompletableFuture<Channel> connectToPhysicalAddress(Channel channel, InetSocketAddress physicalAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void releaseConnection(ClientCnx cnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    int getPoolSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(ConnectionPool.class);

    public void doMarkAndReleaseUselessConnections() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<CompletableFuture<ClientCnx>> getConnections() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
