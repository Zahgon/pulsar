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

import static com.google.common.base.Preconditions.checkArgument;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.epoll.EpollSocketChannel;
import io.netty.handler.codec.haproxy.HAProxyMessage;
import io.netty.handler.ssl.SslHandler;
import io.netty.resolver.dns.DnsAddressResolverGroup;
import io.netty.util.concurrent.ScheduledFuture;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.channels.ClosedChannelException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import javax.naming.AuthenticationException;
import javax.net.ssl.SSLSession;
import lombok.Getter;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.authentication.AuthenticationProvider;
import org.apache.pulsar.broker.authentication.AuthenticationState;
import org.apache.pulsar.broker.limiter.ConnectionController;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConnectionPool;
import org.apache.pulsar.client.impl.PulsarChannelInitializer;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConfigurationDataUtils;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.CommandAuthResponse;
import org.apache.pulsar.common.api.proto.CommandConnect;
import org.apache.pulsar.common.api.proto.CommandConnected;
import org.apache.pulsar.common.api.proto.CommandGetSchema;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandLookupTopic;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadata;
import org.apache.pulsar.common.api.proto.FeatureFlags;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.configuration.anonymizer.DefaultAuthenticationRoleLoggingAnonymizer;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.PulsarHandler;
import org.apache.pulsar.common.util.Runnables;
import org.apache.pulsar.common.util.netty.NettyChannelUtil;
import org.apache.pulsar.policies.data.loadbalancer.ServiceLookupData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles incoming discovery request from client and sends appropriate response back to client.
 * <p>
 * Please see {@link org.apache.pulsar.common.protocol.PulsarDecoder} javadoc for important details about handle* method
 * parameter instance lifecycle.
 */
public class ProxyConnection extends PulsarHandler {

    private static final Logger LOG = LoggerFactory.getLogger(ProxyConnection.class);

    // ConnectionPool is used by the proxy to issue lookup requests. It is null when doing direct broker proxying.
    private ConnectionPool connectionPool;

    private final AtomicLong requestIdGenerator = new AtomicLong(ThreadLocalRandom.current().nextLong(0, Long.MAX_VALUE / 2));

    private final ProxyService service;

    private final DnsAddressResolverGroup dnsAddressResolverGroup;

    private State state;

    private LookupProxyHandler lookupProxyHandler = null;

    @Getter
    private DirectProxyHandler directProxyHandler = null;

    private ScheduledFuture<?> authRefreshTask;

    // When authChallengeSentTime is not Long.MAX_VALUE, it means the proxy is waiting for the client to respond
    // to an auth challenge. When authChallengeSentTime is Long.MAX_VALUE, there are no pending auth challenges.
    private long authChallengeSentTime = Long.MAX_VALUE;

    private FeatureFlags features;

    private Set<CompletableFuture<AuthData>> pendingBrokerAuthChallenges = null;

    private final BrokerProxyValidator brokerProxyValidator;

    private final ConnectionController connectionController;

    String clientAuthRole;

    volatile AuthData clientAuthData;

    String clientAuthMethod;

    String clientVersion;

    private String authMethod = "none";

    AuthenticationProvider authenticationProvider;

    AuthenticationState authState;

    private ClientConfigurationData clientConf;

    private boolean hasProxyToBrokerUrl;

    private int protocolVersionToAdvertise;

    private String proxyToBrokerUrl;

    private HAProxyMessage haProxyMessage;

    private final DefaultAuthenticationRoleLoggingAnonymizer authenticationRoleLoggingAnonymizer;

    protected static final Integer SPLICE_BYTES = 1024 * 1024 * 1024;

    private static final byte[] EMPTY_CREDENTIALS = new byte[0];

    boolean isTlsInboundChannel = false;

    enum State {

        Init,
        // Connecting between user client and proxy server.
        // Mutual authn needs verify between client and proxy server several times.
        Connecting,
        // Proxy the lookup requests to a random broker
        // Follow redirects
        ProxyLookupRequests,
        // Connecting to the broker
        ProxyConnectingToBroker,
        // If we are proxying a connection to a specific broker, we
        // are just forwarding data between the 2 connections, without
        // looking into it
        ProxyConnectionToBroker,
        Closing,
        Closed;

        boolean isAuthenticatedState() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    ConnectionPool getConnectionPool() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ProxyConnection(ProxyService proxyService, DnsAddressResolverGroup dnsAddressResolverGroup) {
        super(proxyService.getConfiguration().getKeepAliveIntervalSeconds(), TimeUnit.SECONDS);
        this.service = proxyService;
        this.dnsAddressResolverGroup = dnsAddressResolverGroup;
        this.state = State.Init;
        this.brokerProxyValidator = service.getBrokerProxyValidator();
        this.connectionController = proxyService.getConnectionController();
        this.authenticationRoleLoggingAnonymizer = new DefaultAuthenticationRoleLoggingAnonymizer(proxyService.getConfiguration().getAuthenticationRoleLoggingAnonymizer());
    }

    @Override
    public void channelRegistered(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void channelUnregistered(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void channelInactive(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void channelRead(final ChannelHandlerContext ctx, Object msg) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static ChannelPromise spliceNIC2NIC(EpollSocketChannel inboundChannel, EpollSocketChannel outboundChannel, int spliceLength) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static boolean isTlsChannel(Channel channel) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized void completeConnect() throws PulsarClientException {
        checkArgument(state == State.Connecting);
        String maybeAnonymizedClientAuthRole = authenticationRoleLoggingAnonymizer.anonymize(clientAuthRole);
        LOG.info("[{}] complete connection, init proxy handler. authenticated with {} role {}, hasProxyToBrokerUrl: {}", remoteAddress, authMethod, maybeAnonymizedClientAuthRole, hasProxyToBrokerUrl);
        if (hasProxyToBrokerUrl) {
            // Optimize proxy connection to fail-fast if the target broker isn't active
            // Pulsar client will retry connecting after a back off timeout
            if (service.getConfiguration().isCheckActiveBrokers() && !isBrokerActive(proxyToBrokerUrl)) {
                state = State.Closing;
                LOG.warn("[{}] Target broker '{}' isn't available. authenticated with {} role {}.", remoteAddress, proxyToBrokerUrl, authMethod, maybeAnonymizedClientAuthRole);
                final ByteBuf msg = Commands.newError(-1, ServerError.ServiceNotReady, "Target broker isn't available.");
                writeAndFlushAndClose(msg);
                return;
            }
            state = State.ProxyConnectingToBroker;
            brokerProxyValidator.resolveAndCheckTargetAddress(proxyToBrokerUrl).thenAcceptAsync(this::connectToBroker, ctx.executor()).exceptionally(throwable -> {
                if (throwable instanceof TargetAddressDeniedException || throwable.getCause() instanceof TargetAddressDeniedException) {
                    TargetAddressDeniedException targetAddressDeniedException = (TargetAddressDeniedException) (throwable instanceof TargetAddressDeniedException ? throwable : throwable.getCause());
                    LOG.warn("[{}] Target broker '{}' cannot be validated. {}. authenticated with {} role {}.", remoteAddress, proxyToBrokerUrl, targetAddressDeniedException.getMessage(), authMethod, maybeAnonymizedClientAuthRole);
                } else {
                    LOG.error("[{}] Error validating target broker '{}'. authenticated with {} role {}.", remoteAddress, proxyToBrokerUrl, authMethod, maybeAnonymizedClientAuthRole, throwable);
                }
                final ByteBuf msg = Commands.newError(-1, ServerError.ServiceNotReady, "Target broker cannot be validated.");
                writeAndFlushAndClose(msg);
                return null;
            });
        } else {
            // Client is doing a lookup, we can consider the handshake complete
            // and we'll take care of just topics and partitions metadata lookups
            Supplier<ClientCnx> clientCnxSupplier;
            if (service.getConfiguration().isAuthenticationEnabled()) {
                clientCnxSupplier = () -> new ProxyClientCnx(clientConf, service.getWorkerGroup(), clientAuthRole, clientAuthMethod, protocolVersionToAdvertise, service.getConfiguration().isForwardAuthorizationCredentials(), this);
            } else {
                clientCnxSupplier = () -> new ClientCnx(InstrumentProvider.NOOP, clientConf, service.getWorkerGroup(), protocolVersionToAdvertise);
            }
            if (this.connectionPool == null) {
                this.connectionPool = new ConnectionPool(InstrumentProvider.NOOP, clientConf, service.getWorkerGroup(), clientCnxSupplier, Optional.of(() -> dnsAddressResolverGroup.getResolver(service.getWorkerGroup().next())), null);
            } else {
                LOG.error("BUG! Connection Pool has already been created for proxy connection to {} state {} role {}", remoteAddress, state, maybeAnonymizedClientAuthRole);
            }
            state = State.ProxyLookupRequests;
            lookupProxyHandler = service.newLookupProxyHandler(this);
            startAuthRefreshTaskIfNotStarted();
            final ByteBuf msg = Commands.newConnected(protocolVersionToAdvertise, false);
            writeAndFlush(msg);
        }
    }

    private void handleBrokerConnected(DirectProxyHandler directProxyHandler, CommandConnected connected) {
        assert ctx.executor().inEventLoop();
        if (state == State.ProxyConnectingToBroker && ctx.channel().isOpen() && this.directProxyHandler == null) {
            this.directProxyHandler = directProxyHandler;
            state = State.ProxyConnectionToBroker;
            int maxMessageSize = connected.hasMaxMessageSize() ? connected.getMaxMessageSize() : Commands.INVALID_MAX_MESSAGE_SIZE;
            final ByteBuf msg = Commands.newConnected(connected.getProtocolVersion(), maxMessageSize, connected.hasFeatureFlags() && connected.getFeatureFlags().isSupportsTopicWatchers());
            writeAndFlush(msg);
            // Start auth refresh task only if we are not forwarding authorization credentials
            if (!service.getConfiguration().isForwardAuthorizationCredentials()) {
                startAuthRefreshTaskIfNotStarted();
            }
        } else {
            LOG.warn("[{}] Channel is {}. ProxyConnection is in {}. " + "Closing connection to broker '{}'.", remoteAddress, ctx.channel().isOpen() ? "open" : "already closed", state != State.ProxyConnectingToBroker ? "invalid state " + state : "state " + state, proxyToBrokerUrl);
            directProxyHandler.close();
            ctx.close();
        }
    }

    private void connectToBroker(InetSocketAddress brokerAddress) {
        assert ctx.executor().inEventLoop();
        DirectProxyHandler directProxyHandler = new DirectProxyHandler(service, this);
        directProxyHandler.connect(proxyToBrokerUrl, brokerAddress, protocolVersionToAdvertise, features);
    }

    public void brokerConnected(DirectProxyHandler directProxyHandler, CommandConnected connected) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // According to auth result, send newConnected or newAuthChallenge command.
    private void doAuthentication(AuthData clientData) throws Exception {
        authState.authenticateAsync(clientData).whenCompleteAsync((authChallenge, throwable) -> {
            if (throwable == null) {
                authChallengeSuccessCallback(authChallenge);
            } else {
                authenticationFailedCallback(throwable);
            }
        }, ctx.executor());
    }

    protected void authenticationFailedCallback(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Always run in this class's event loop.
    protected void authChallengeSuccessCallback(AuthData authChallenge) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void startAuthRefreshTaskIfNotStarted() {
        if (service.getConfiguration().isAuthenticationEnabled() && service.getConfiguration().getAuthenticationRefreshCheckSeconds() > 0 && authRefreshTask == null) {
            authRefreshTask = ctx.executor().scheduleAtFixedRate(Runnables.catchingAndLoggingThrowables(this::refreshAuthenticationCredentialsAndCloseIfTooExpired), service.getConfiguration().getAuthenticationRefreshCheckSeconds(), service.getConfiguration().getAuthenticationRefreshCheckSeconds(), TimeUnit.SECONDS);
        }
    }

    private void refreshAuthenticationCredentialsAndCloseIfTooExpired() {
        assert ctx.executor().inEventLoop();
        // Only check expiration in authenticated states
        if (!state.isAuthenticatedState()) {
            return;
        }
        if (!authState.isExpired()) {
            // Credentials are still valid. Nothing to do at this point
            return;
        }
        // If we are not forwarding authorization credentials to the broker, the broker cannot
        // refresh the client's credentials. In this case, we must close the connection immediately
        // when credentials expire.
        if (!service.getConfiguration().isForwardAuthorizationCredentials()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("[{}] Closing connection because client credentials have expired and " + "forwardAuthorizationCredentials is disabled (broker cannot refresh)", remoteAddress);
            }
            ctx.close();
            return;
        }
        if (System.nanoTime() - authChallengeSentTime > TimeUnit.SECONDS.toNanos(service.getConfiguration().getAuthenticationRefreshCheckSeconds())) {
            LOG.warn("[{}] Closing connection after timeout on refreshing auth credentials", remoteAddress);
            ctx.close();
        }
        maybeSendAuthChallenge();
    }

    private void maybeSendAuthChallenge() {
        assert ctx.executor().inEventLoop();
        if (!supportsAuthenticationRefresh()) {
            LOG.warn("[{}] Closing connection because client doesn't support auth credentials refresh", remoteAddress);
            ctx.close();
            return;
        } else if (authChallengeSentTime != Long.MAX_VALUE) {
            // If the proxy sent a refresh but hasn't yet heard back, do not send another challenge.
            return;
        } else if (service.getConfiguration().getAuthenticationRefreshCheckSeconds() < 1) {
            // Without the refresh check enabled, there is no way to guarantee the ProxyConnection will close
            // this connection if the client fails to respond to the auth challenge with valid auth data.
            // The cost is minimal since the client can recreate the connection. This logic prevents a leak.
            LOG.warn("[{}] Closing connection because auth credentials refresh is disabled", remoteAddress);
            ctx.close();
            return;
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("[{}] Refreshing authentication credentials", remoteAddress);
        }
        try {
            AuthData challenge = authState.refreshAuthentication();
            writeAndFlush(Commands.newAuthChallenge(authMethod, challenge, protocolVersionToAdvertise));
            if (LOG.isDebugEnabled()) {
                LOG.debug("[{}] Sent auth challenge to client to refresh credentials with method: {}.", remoteAddress, authMethod);
            }
            authChallengeSentTime = System.nanoTime();
        } catch (AuthenticationException e) {
            LOG.warn("[{}] Failed to refresh authentication: {}", remoteAddress, e);
            ctx.close();
        }
    }

    @Override
    protected void handleConnect(CommandConnect connect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleAuthResponse(CommandAuthResponse authResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handlePartitionMetadataRequest(CommandPartitionedTopicMetadata partitionMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleGetTopicsOfNamespace(CommandGetTopicsOfNamespace commandGetTopicsOfNamespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleGetSchema(CommandGetSchema commandGetSchema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleLookup(CommandLookupTopic lookup) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    ClientConfigurationData createClientConfiguration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static int getProtocolVersionToAdvertise(CommandConnect connect) {
        return Math.min(connect.getProtocolVersion(), Commands.getCurrentProtocolVersion());
    }

    long newRequestId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Authentication getClientAuthentication() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean isHandshakeCompleted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    SocketAddress clientAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    ChannelHandlerContext ctx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasHAProxyMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public HAProxyMessage getHAProxyMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isBrokerActive(String targetBrokerHostPort) {
        for (ServiceLookupData serviceLookupData : getAvailableBrokers()) {
            if (matchesHostAndPort("pulsar://", serviceLookupData.getPulsarServiceUrl(), targetBrokerHostPort) || matchesHostAndPort("pulsar+ssl://", serviceLookupData.getPulsarServiceUrlTls(), targetBrokerHostPort)) {
                return true;
            }
        }
        return false;
    }

    private List<? extends ServiceLookupData> getAvailableBrokers() {
        if (service.getDiscoveryProvider() == null) {
            LOG.warn("Unable to retrieve active brokers. service.getDiscoveryProvider() is null." + "zookeeperServers and configurationStoreServers must be configured in proxy configuration " + "when checkActiveBrokers is enabled.");
            return Collections.emptyList();
        }
        try {
            return service.getDiscoveryProvider().getAvailableBrokers();
        } catch (PulsarServerException e) {
            LOG.error("Unable to get available brokers", e);
            return Collections.emptyList();
        }
    }

    static boolean matchesHostAndPort(String expectedPrefix, String pulsarServiceUrl, String brokerHostPort) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void writeAndFlush(ByteBuf cmd) {
        NettyChannelUtil.writeAndFlushWithVoidPromise(ctx, cmd);
    }

    private void writeAndFlushAndClose(ByteBuf cmd) {
        NettyChannelUtil.writeAndFlushWithClosePromise(ctx, cmd);
    }

    boolean supportsAuthenticationRefresh() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    AuthData getClientAuthData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<AuthData> getValidClientAuthData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
