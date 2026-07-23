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
package org.apache.pulsar.broker.service;

import static com.google.common.base.Preconditions.checkArgument;
import static javax.ws.rs.core.Response.Status.INTERNAL_SERVER_ERROR;
import static javax.ws.rs.core.Response.Status.NOT_FOUND;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.broker.admin.impl.PersistentTopicsBase.unsafeGetPartitionedTopicMetadataAsync;
import static org.apache.pulsar.broker.lookup.TopicLookupBase.lookupTopicAsync;
import static org.apache.pulsar.broker.service.ServerCnxThrottleTracker.ThrottleType;
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.getMigratedClusterUrlAsync;
import static org.apache.pulsar.broker.service.schema.BookkeeperSchemaStorage.ignoreUnrecoverableBKException;
import static org.apache.pulsar.common.api.proto.ProtocolVersion.v5;
import static org.apache.pulsar.common.naming.Constants.WEBSOCKET_DUMMY_ORIGINAL_PRINCIPLE;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.apache.pulsar.common.protocol.Commands.newLookupErrorResponse;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.handler.codec.haproxy.HAProxyMessage;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.concurrent.FastThreadLocal;
import io.netty.util.concurrent.Promise;
import io.netty.util.concurrent.ScheduledFuture;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import javax.naming.AuthenticationException;
import javax.net.ssl.SSLSession;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Response;
import lombok.Getter;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authentication.AuthenticationDataSubscription;
import org.apache.pulsar.broker.authentication.AuthenticationProvider;
import org.apache.pulsar.broker.authentication.AuthenticationState;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.limiter.ConnectionController;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServerMetadataException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionNotFoundException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicNotFoundException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.schema.SchemaRegistryService;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.InvalidSchemaDataException;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.schema.SchemaInfoUtil;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxn;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxn;
import org.apache.pulsar.common.api.proto.CommandAuthResponse;
import org.apache.pulsar.common.api.proto.CommandCloseConsumer;
import org.apache.pulsar.common.api.proto.CommandCloseProducer;
import org.apache.pulsar.common.api.proto.CommandConnect;
import org.apache.pulsar.common.api.proto.CommandConsumerStats;
import org.apache.pulsar.common.api.proto.CommandEndTxn;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnPartition;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnSubscription;
import org.apache.pulsar.common.api.proto.CommandFlow;
import org.apache.pulsar.common.api.proto.CommandGetLastMessageId;
import org.apache.pulsar.common.api.proto.CommandGetOrCreateSchema;
import org.apache.pulsar.common.api.proto.CommandGetSchema;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandLookupTopic;
import org.apache.pulsar.common.api.proto.CommandNewTxn;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadata;
import org.apache.pulsar.common.api.proto.CommandProducer;
import org.apache.pulsar.common.api.proto.CommandRedeliverUnacknowledgedMessages;
import org.apache.pulsar.common.api.proto.CommandSeek;
import org.apache.pulsar.common.api.proto.CommandSend;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.CommandTcClientConnectRequest;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.CommandUnsubscribe;
import org.apache.pulsar.common.api.proto.CommandWatchTopicList;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListClose;
import org.apache.pulsar.common.api.proto.FeatureFlags;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.Schema;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.configuration.anonymizer.DefaultAuthenticationRoleLoggingAnonymizer;
import org.apache.pulsar.common.intercept.InterceptException;
import org.apache.pulsar.common.lookup.data.LookupData;
import org.apache.pulsar.common.naming.Metadata;
import org.apache.pulsar.common.naming.NamedEntity;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.CommandUtils;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.PulsarHandler;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterImpl;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.StringInterner;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.apache.pulsar.common.util.netty.NettyChannelUtil;
import org.apache.pulsar.common.util.netty.NettyFutureUtil;
import org.apache.pulsar.functions.utils.Exceptions;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.exceptions.CoordinatorException;
import org.apache.pulsar.transaction.coordinator.impl.MLTransactionMetadataStore;
import org.apache.pulsar.utils.TimedSingleThreadRateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Channel handler for the Pulsar broker.
 * <p>
 * Please see {@link org.apache.pulsar.common.protocol.PulsarDecoder} javadoc for important details about handle* method
 * parameter instance lifecycle.
 */
public class ServerCnx extends PulsarHandler implements TransportCnx {

    private static final Logger PAUSE_RECEIVING_LOG = LoggerFactory.getLogger(ServerCnx.class.getName() + ".pauseReceiving");

    private final BrokerService service;

    private final SchemaRegistryService schemaService;

    private final String listenerName;

    private final Map<Long, Long> recentlyClosedProducers;

    private final ConcurrentLongHashMap<CompletableFuture<Producer>> producers;

    private final ConcurrentLongHashMap<CompletableFuture<Consumer>> consumers;

    private final boolean enableSubscriptionPatternEvaluation;

    private final boolean enableTopicListWatcher;

    private final int maxSubscriptionPatternLength;

    private final TopicListService topicListService;

    private final BrokerInterceptor brokerInterceptor;

    private State state;

    private volatile boolean isActive = true;

    private String authRole = null;

    private volatile AuthenticationDataSource authenticationData;

    private AuthenticationProvider authenticationProvider;

    private AuthenticationState authState;

    // In case of proxy, if the authentication credentials are forwardable,
    // it will hold the credentials of the original client
    private AuthenticationState originalAuthState;

    private volatile AuthenticationDataSource originalAuthData;

    // Keep temporarily in order to verify after verifying proxy's authData
    private AuthData originalAuthDataCopy;

    private boolean pendingAuthChallengeResponse = false;

    private ScheduledFuture<?> authRefreshTask;

    private final DefaultAuthenticationRoleLoggingAnonymizer authenticationRoleLoggingAnonymizer;

    // Max number of pending requests per connections. If multiple producers are sharing the same connection the flow
    // control done by a single producer might not be enough to prevent write spikes on the broker.
    private final int maxPendingSendRequests;

    private final int resumeReadsThreshold;

    private int pendingSendRequest = 0;

    private final String replicatorPrefix;

    private String clientVersion = null;

    private String proxyVersion = null;

    private String clientSourceAddressAndPort;

    private int nonPersistentPendingMessages = 0;

    private final int maxNonPersistentPendingMessages;

    private String originalPrincipal = null;

    private final boolean schemaValidationEnforced;

    private String authMethod = "none";

    private final int maxMessageSize;

    private boolean preciseDispatcherFlowControl;

    private boolean encryptionRequireOnProducer;

    @Getter
    private FeatureFlags features;

    private PulsarCommandSender commandSender;

    private final ConnectionController connectionController;

    private static final KeySharedMeta emptyKeySharedMeta = new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT);

    private final long maxPendingBytesPerThread;

    private final long resumeThresholdPendingBytesPerThread;

    private final long connectionLivenessCheckTimeoutMillis;

    private final TopicsPattern.RegexImplementation topicsPatternImplementation;

    private final boolean pauseReceivingRequestsIfUnwritable;

    private final TimedSingleThreadRateLimiter requestRateLimiter;

    private final int pauseReceivingCooldownMilliSeconds;

    private boolean pausedDueToRateLimitation = false;

    private AsyncDualMemoryLimiterImpl maxTopicListInFlightLimiter;

    // Tracks and limits number of bytes pending to be published from a single specific IO thread.
    static final class PendingBytesPerThreadTracker {

        private static final FastThreadLocal<PendingBytesPerThreadTracker> pendingBytesPerThread = new FastThreadLocal<>() {

            @Override
            protected PendingBytesPerThreadTracker initialValue() throws Exception {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };

        private long pendingBytes;

        private boolean limitExceeded;

        public static PendingBytesPerThreadTracker getInstance() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void incrementPublishBytes(long bytes, long maxPendingBytesPerThread) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void decrementPublishBytes(long bytes, long resumeThresholdPendingBytesPerThread) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    // A set of connections tied to the current thread
    private static final FastThreadLocal<Set<ServerCnx>> cnxsPerThread = new FastThreadLocal<>() {

        @Override
        protected Set<ServerCnx> initialValue() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    enum State {

        Start, Connected, Failed, Connecting
    }

    @Getter
    private final ServerCnxThrottleTracker throttleTracker;

    public ServerCnx(PulsarService pulsar) {
        this(pulsar, null);
    }

    public ServerCnx(PulsarService pulsar, String listenerName) {
        // pulsar.getBrokerService() can sometimes be null in unit tests when using mocks
        // the null check is a workaround for #13620
        super(pulsar.getBrokerService() != null ? pulsar.getBrokerService().getKeepAliveIntervalSeconds() : 0, TimeUnit.SECONDS);
        this.pauseReceivingRequestsIfUnwritable = pulsar.getConfig().isPulsarChannelPauseReceivingRequestsIfUnwritable();
        this.requestRateLimiter = new TimedSingleThreadRateLimiter(pulsar.getConfig().getPulsarChannelPauseReceivingCooldownRateLimitPermits(), pulsar.getConfig().getPulsarChannelPauseReceivingCooldownRateLimitPeriodMs(), TimeUnit.MILLISECONDS);
        this.pauseReceivingCooldownMilliSeconds = pulsar.getConfig().getPulsarChannelPauseReceivingCooldownMs();
        this.service = pulsar.getBrokerService();
        this.schemaService = pulsar.getSchemaRegistryService();
        this.listenerName = listenerName;
        this.state = State.Start;
        ServiceConfiguration conf = pulsar.getConfiguration();
        this.connectionLivenessCheckTimeoutMillis = conf.getConnectionLivenessCheckTimeoutMillis();
        // This maps are not heavily contended since most accesses are within the cnx thread
        this.producers = ConcurrentLongHashMap.<CompletableFuture<Producer>>newBuilder().expectedItems(8).concurrencyLevel(1).build();
        this.consumers = ConcurrentLongHashMap.<CompletableFuture<Consumer>>newBuilder().expectedItems(8).concurrencyLevel(1).build();
        this.recentlyClosedProducers = new ConcurrentHashMap<>();
        this.replicatorPrefix = conf.getReplicatorPrefix();
        this.maxNonPersistentPendingMessages = conf.getMaxConcurrentNonPersistentMessagePerConnection();
        this.schemaValidationEnforced = conf.isSchemaValidationEnforced();
        this.maxMessageSize = conf.getMaxMessageSize();
        this.maxPendingSendRequests = conf.getMaxPendingPublishRequestsPerConnection();
        this.resumeReadsThreshold = maxPendingSendRequests / 2;
        this.preciseDispatcherFlowControl = conf.isPreciseDispatcherFlowControl();
        this.encryptionRequireOnProducer = conf.isEncryptionRequireOnProducer();
        // Assign a portion of max-pending bytes to each IO thread
        this.maxPendingBytesPerThread = conf.getMaxMessagePublishBufferSizeInMB() * 1024L * 1024L / conf.getNumIOThreads();
        this.resumeThresholdPendingBytesPerThread = this.maxPendingBytesPerThread / 2;
        this.connectionController = new ConnectionController.DefaultConnectionController(conf.getBrokerMaxConnections(), conf.getBrokerMaxConnectionsPerIp());
        this.maxTopicListInFlightLimiter = pulsar.getBrokerService().getMaxTopicListInFlightLimiter();
        this.enableSubscriptionPatternEvaluation = conf.isEnableBrokerSideSubscriptionPatternEvaluation();
        this.enableTopicListWatcher = conf.isEnableBrokerTopicListWatcher();
        this.maxSubscriptionPatternLength = conf.getSubscriptionPatternMaxLength();
        this.topicListService = new TopicListService(pulsar, this, enableSubscriptionPatternEvaluation, maxSubscriptionPatternLength);
        this.brokerInterceptor = this.service != null ? this.service.getInterceptor() : null;
        this.throttleTracker = new ServerCnxThrottleTracker(this);
        topicsPatternImplementation = conf.getTopicsPatternRegexImplementation();
        this.authenticationRoleLoggingAnonymizer = new DefaultAuthenticationRoleLoggingAnonymizer(conf.getAuthenticationRoleLoggingAnonymizer());
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkPauseReceivingRequestsAfterResumeRateLimit(BaseCommand cmd) {
        if (!pauseReceivingRequestsIfUnwritable || pauseReceivingCooldownMilliSeconds <= 0 || cmd.getType() == BaseCommand.Type.PONG || cmd.getType() == BaseCommand.Type.PING) {
            return;
        }
        if (PAUSE_RECEIVING_LOG.isDebugEnabled()) {
            final ChannelOutboundBuffer outboundBuffer = ctx.channel().unsafe().outboundBuffer();
            if (outboundBuffer != null) {
                PAUSE_RECEIVING_LOG.debug("Start to handle request [{}], totalPendingWriteBytes: {}, channel" + " isWritable: {}", cmd.getType(), outboundBuffer.totalPendingWriteBytes(), ctx.channel().isWritable());
            } else {
                PAUSE_RECEIVING_LOG.debug("Start to handle request [{}], channel isWritable: {}", cmd.getType(), ctx.channel().isWritable());
            }
        }
        // "requestRateLimiter" will return the permits that you acquired if it is not opening(has been called
        // "timingOpen(duration)").
        if (requestRateLimiter.acquire(1) == 0 && !pausedDueToRateLimitation) {
            log.warn("[{}] Reached rate limitation", this);
            // Stop receiving requests.
            pausedDueToRateLimitation = true;
            getThrottleTracker().markThrottled(ThrottleType.ConnectionPauseReceivingCooldownRateLimit);
            // Resume after 1 second.
            ctx.channel().eventLoop().schedule(() -> {
                if (pausedDueToRateLimitation) {
                    log.info("[{}] Resuming connection after rate limitation", this);
                    getThrottleTracker().unmarkThrottled(ThrottleType.ConnectionPauseReceivingCooldownRateLimit);
                    pausedDueToRateLimitation = false;
                }
            }, requestRateLimiter.getPeriodAtMs(), TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // ////
    // // Incoming commands handling
    // ////
    private CompletableFuture<Boolean> isTopicOperationAllowed(TopicName topicName, TopicOperation operation, AuthenticationDataSource authDataSource, AuthenticationDataSource originalAuthDataSource) {
        if (!service.isAuthorizationEnabled()) {
            return CompletableFuture.completedFuture(true);
        }
        CompletableFuture<Boolean> result = service.getAuthorizationService().allowTopicOperationAsync(topicName, operation, originalPrincipal, authRole, originalAuthDataSource != null ? originalAuthDataSource : authDataSource, authDataSource);
        result.thenAccept(isAuthorized -> {
            if (!isAuthorized) {
                log.warn("Role {} or OriginalRole {} is not authorized to perform operation {} on topic {}", authRole, originalPrincipal, operation, topicName);
            }
        });
        return result;
    }

    private CompletableFuture<Boolean> isTopicOperationAllowed(TopicName topicName, String subscriptionName, TopicOperation operation) {
        if (service.isAuthorizationEnabled()) {
            AuthenticationDataSource authDataSource = new AuthenticationDataSubscription(authenticationData, subscriptionName);
            AuthenticationDataSource originalAuthDataSource = null;
            if (originalAuthData != null) {
                originalAuthDataSource = new AuthenticationDataSubscription(originalAuthData, subscriptionName);
            }
            return isTopicOperationAllowed(topicName, operation, authDataSource, originalAuthDataSource);
        } else {
            return CompletableFuture.completedFuture(true);
        }
    }

    @Override
    protected void handleLookup(CommandLookupTopic lookupParam) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void writeAndFlush(ByteBuf cmd) {
        NettyChannelUtil.writeAndFlushWithVoidPromise(ctx, cmd);
    }

    @Override
    protected void handlePartitionMetadataRequest(CommandPartitionedTopicMetadata partitionMetadataParam) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleConsumerStats(CommandConsumerStats commandConsumerStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    ByteBuf createConsumerStatsResponse(Consumer consumer, long requestId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // complete the connect and sent newConnected command
    private void completeConnect(int clientProtoVersion, String clientVersion) {
        if (service.isAuthenticationEnabled()) {
            if (service.isAuthorizationEnabled()) {
                if (!service.getAuthorizationService().isValidOriginalPrincipal(authRole, originalPrincipal, remoteAddress, false)) {
                    state = State.Failed;
                    service.getPulsarStats().recordConnectionCreateFail();
                    final ByteBuf msg = Commands.newError(-1, ServerError.AuthorizationError, "Invalid roles.");
                    NettyChannelUtil.writeAndFlushWithClosePromise(ctx, msg);
                    return;
                }
                if (proxyVersion != null && !service.getAuthorizationService().isProxyRole(authRole)) {
                    // Only allow proxyVersion to be set when connecting with a proxy
                    state = State.Failed;
                    service.getPulsarStats().recordConnectionCreateFail();
                    final ByteBuf msg = Commands.newError(-1, ServerError.AuthorizationError, "Must not set proxyVersion without connecting as a ProxyRole.");
                    NettyChannelUtil.writeAndFlushWithClosePromise(ctx, msg);
                    return;
                }
            }
            maybeScheduleAuthenticationCredentialsRefresh();
        }
        writeAndFlush(Commands.newConnected(clientProtoVersion, maxMessageSize, enableTopicListWatcher));
        state = State.Connected;
        service.getPulsarStats().recordConnectionCreateSuccess();
        if (log.isDebugEnabled()) {
            log.debug("[{}] connect state change to : [{}]", remoteAddress, State.Connected.name());
        }
        setRemoteEndpointProtocolVersion(clientProtoVersion);
        if (isNotBlank(clientVersion)) {
            this.clientVersion = StringInterner.intern(clientVersion);
        }
        if (!service.isAuthenticationEnabled()) {
            log.info("[{}] connected with clientVersion={}, clientProtocolVersion={}, proxyVersion={}", remoteAddress, clientVersion, clientProtoVersion, proxyVersion);
        } else if (originalPrincipal != null) {
            log.info("[{}] connected role={} and originalAuthRole={} using authMethod={}, clientVersion={}, " + "clientProtocolVersion={}, proxyVersion={}", remoteAddress, authenticationRoleLoggingAnonymizer.anonymize(authRole), authenticationRoleLoggingAnonymizer.anonymize(originalPrincipal), authMethod, clientVersion, clientProtoVersion, proxyVersion);
        } else {
            log.info("[{}] connected with role={} using authMethod={}, clientVersion={}, clientProtocolVersion={}, " + "proxyVersion={}", remoteAddress, authenticationRoleLoggingAnonymizer.anonymize(authRole), authMethod, clientVersion, clientProtoVersion, proxyVersion);
        }
        if (brokerInterceptor != null) {
            brokerInterceptor.onConnectionCreated(this);
        }
    }

    // According to auth result, send Connected, AuthChallenge, or Error command.
    private void doAuthentication(AuthData clientData, boolean useOriginalAuthState, int clientProtocolVersion, final String clientVersion) {
        // The original auth state can only be set on subsequent auth attempts (and only
        // in presence of a proxy and if the proxy is forwarding the credentials).
        // In this case, the re-validation needs to be done against the original client
        // credentials.
        AuthenticationState authState = useOriginalAuthState ? originalAuthState : this.authState;
        String authRole = useOriginalAuthState ? originalPrincipal : this.authRole;
        if (log.isDebugEnabled()) {
            log.debug("Authenticate using original auth state : {}, role = {}", useOriginalAuthState, authRole);
        }
        authState.authenticateAsync(clientData).whenCompleteAsync((authChallenge, throwable) -> {
            if (throwable == null) {
                authChallengeSuccessCallback(authChallenge, useOriginalAuthState, authRole, clientProtocolVersion, clientVersion);
            } else {
                authenticationFailed(throwable);
            }
        }, ctx.executor());
    }

    public void authChallengeSuccessCallback(AuthData authChallenge, boolean useOriginalAuthState, String authRole, int clientProtocolVersion, String clientVersion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void authenticateOriginalData(int clientProtoVersion, String clientVersion) {
        originalAuthState.authenticateAsync(originalAuthDataCopy).whenCompleteAsync((authChallenge, throwable) -> {
            if (throwable != null) {
                authenticationFailed(throwable);
            } else if (authChallenge != null) {
                // The protocol does not yet handle an auth challenge here.
                // See https://github.com/apache/pulsar/issues/19291.
                authenticationFailed(new AuthenticationException("Failed to authenticate original auth data " + "due to unsupported authChallenge."));
            } else {
                try {
                    // No need to retain these bytes anymore
                    originalAuthDataCopy = null;
                    originalAuthData = originalAuthState.getAuthDataSource();
                    originalPrincipal = originalAuthState.getAuthRole();
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Authenticated original role (forwarded from proxy): {}", remoteAddress, originalPrincipal);
                    }
                    completeConnect(clientProtoVersion, clientVersion);
                } catch (Exception | AssertionError e) {
                    authenticationFailed(e);
                }
            }
        }, ctx.executor());
    }

    // Handle authentication and authentication refresh failures. Must be called from event loop.
    private void authenticationFailed(Throwable t) {
        String operation;
        if (state == State.Connecting) {
            service.getPulsarStats().recordConnectionCreateFail();
            operation = "connect";
        } else {
            operation = "authentication-refresh";
        }
        state = State.Failed;
        logAuthException(remoteAddress, operation, getPrincipal(), Optional.empty(), t);
        final ByteBuf msg = Commands.newError(-1, ServerError.AuthenticationError, "Failed to authenticate");
        NettyChannelUtil.writeAndFlushWithClosePromise(ctx, msg);
    }

    /**
     * Method to initialize the {@link #authRefreshTask} task.
     */
    private void maybeScheduleAuthenticationCredentialsRefresh() {
        assert ctx.executor().inEventLoop();
        assert authRefreshTask == null;
        if (authState == null) {
            // Authentication is disabled or there's no local state to refresh
            return;
        }
        authRefreshTask = ctx.executor().scheduleAtFixedRate(this::refreshAuthenticationCredentials, service.getPulsar().getConfig().getAuthenticationRefreshCheckSeconds(), service.getPulsar().getConfig().getAuthenticationRefreshCheckSeconds(), TimeUnit.SECONDS);
    }

    private void refreshAuthenticationCredentials() {
        assert ctx.executor().inEventLoop();
        AuthenticationState authState = this.originalAuthState != null ? originalAuthState : this.authState;
        if (getState() == State.Failed) {
            // Happens when an exception is thrown that causes this connection to close.
            return;
        } else if (!authState.isExpired()) {
            // Credentials are still valid. Nothing to do at this point
            return;
        } else if (originalPrincipal != null && originalAuthState == null) {
            // This case is only checked when the authState is expired because we've reached a point where
            // authentication needs to be refreshed, but the protocol does not support it unless the proxy forwards
            // the originalAuthData.
            log.info("[{}] Cannot revalidate user credential when using proxy and" + " not forwarding the credentials. Closing connection", remoteAddress);
            ctx.close();
            return;
        }
        if (!supportsAuthenticationRefresh()) {
            log.warn("[{}] Closing connection because client doesn't support auth credentials refresh", remoteAddress);
            ctx.close();
            return;
        }
        if (pendingAuthChallengeResponse) {
            log.warn("[{}] Closing connection after timeout on refreshing auth credentials", remoteAddress);
            ctx.close();
            return;
        }
        log.info("[{}] Refreshing authentication credentials for originalPrincipal {} and authRole {}", remoteAddress, originalPrincipal, this.authRole);
        try {
            AuthData brokerData = authState.refreshAuthentication();
            writeAndFlush(Commands.newAuthChallenge(authMethod, brokerData, getRemoteEndpointProtocolVersion()));
            if (log.isDebugEnabled()) {
                log.debug("[{}] Sent auth challenge to client to refresh credentials with method: {}.", remoteAddress, authMethod);
            }
            pendingAuthChallengeResponse = true;
        } catch (AuthenticationException e) {
            log.warn("[{}] Failed to refresh authentication: {}", remoteAddress, e);
            ctx.close();
        }
    }

    private static final byte[] emptyArray = new byte[0];

    @Override
    protected void handleConnect(CommandConnect connect) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleAuthResponse(CommandAuthResponse authResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleSubscribe(final CommandSubscribe subscribe) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void redirectOrFailMigratedConsumer(long requestId, long consumerId, String subscriptionName, TopicName topicName, CompletableFuture<Consumer> consumerFuture, Throwable exception, Optional<ClusterUrl> clusterURL) {
        if (clusterURL.isPresent()) {
            log.info("[{}] redirect migrated consumer to topic {}: consumerId={}, subName={}, {}", remoteAddress, topicName, consumerId, subscriptionName, exception.getCause().getMessage());
            boolean msgSent = commandSender.sendTopicMigrated(ResourceType.Consumer, consumerId, clusterURL.get().getBrokerServiceUrl(), clusterURL.get().getBrokerServiceUrlTls());
            if (!msgSent) {
                log.info("consumer client doesn't support topic migration handling {}-{}-{}", topicName, remoteAddress, consumerId);
            }
            consumers.remove(consumerId, consumerFuture);
            closeConsumer(consumerId, Optional.empty());
        } else {
            // If client timed out, the future would have been completed by subsequent close.
            // Send error back to client, only if not completed already.
            if (consumerFuture.completeExceptionally(exception)) {
                commandSender.sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(exception.getCause()), exception.getCause().getMessage());
            }
            consumers.remove(consumerId, consumerFuture);
        }
    }

    private void redirectOrFailMigratedProducer(long requestId, long producerId, String producerName, TopicName topicName, CompletableFuture<Producer> producerFuture, Throwable exception, Optional<ClusterUrl> clusterURL) {
        if (clusterURL.isPresent()) {
            log.info("[{}] redirect migrated producer to topic {}: producerId={}, producerName = {}, {}", remoteAddress, topicName, producerId, producerName, exception.getCause().getMessage());
            boolean msgSent = commandSender.sendTopicMigrated(ResourceType.Producer, producerId, clusterURL.get().getBrokerServiceUrl(), clusterURL.get().getBrokerServiceUrlTls());
            if (!msgSent) {
                log.info("client doesn't support topic migration handling {}-{}-{}", topicName, remoteAddress, producerId);
            }
            producers.remove(producerId, producerFuture);
            closeProducer(producerId, -1L, Optional.empty());
        } else {
            log.error("[{}] Failed to create topic {}, producerId={}", remoteAddress, topicName, producerId, exception);
            if (producerFuture.completeExceptionally(exception)) {
                commandSender.sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(exception.getCause()), exception.getCause().getMessage());
            }
            producers.remove(producerId, producerFuture);
        }
    }

    private void redirectOrFailMigratedProducerInQueue(long requestId, long producerId, String producerName, TopicName topicName, Topic topic, Producer producer, CompletableFuture<Producer> producerFuture, Throwable ex, Optional<ClusterUrl> clusterURL) {
        if (clusterURL.isPresent() && topic.shouldProducerMigrate()) {
            log.info("[{}] redirect migrated producer to topic {}: producerId={}, producerName = {}, {}", remoteAddress, topicName, producerId, producerName, ex.getCause().getMessage());
            boolean msgSent = commandSender.sendTopicMigrated(ResourceType.Producer, producerId, clusterURL.get().getBrokerServiceUrl(), clusterURL.get().getBrokerServiceUrlTls());
            if (!msgSent) {
                log.info("client doesn't support topic migration handling {}-{}-{}", topic, remoteAddress, producerId);
            }
            closeProducer(producer);
        } else {
            if (clusterURL.isPresent()) {
                log.info("Topic {} is migrated but replication backlog exist: " + "producerId = {}, producerName = {}, {}", topicName, producerId, producerName, ex.getCause().getMessage());
            } else {
                log.warn("[{}] failed producer because migration url not configured topic {}: producerId={}, {}", remoteAddress, topicName, producerId, ex.getCause().getMessage());
            }
            producer.closeNow(true);
            if (producerFuture.completeExceptionally(ex)) {
                commandSender.sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(ex), ex.getMessage());
            }
        }
    }

    private SchemaData getSchema(Schema protocolSchema) {
        return SchemaData.builder().data(protocolSchema.getSchemaData()).isDeleted(false).timestamp(System.currentTimeMillis()).user(Strings.nullToEmpty(originalPrincipal)).type(Commands.getSchemaType(protocolSchema.getType())).props(protocolSchema.getPropertiesList().stream().collect(Collectors.toMap(KeyValue::getKey, KeyValue::getValue))).build();
    }

    @Override
    protected void handleProducer(final CommandProducer cmdProducer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void buildProducerAndAddTopic(Topic topic, long producerId, String producerName, long requestId, boolean isEncrypted, Map<String, String> metadata, SchemaVersion schemaVersion, long epoch, boolean userProvidedProducerName, TopicName topicName, ProducerAccessMode producerAccessMode, Optional<Long> topicEpoch, boolean supportsPartialProducer, CompletableFuture<Producer> producerFuture) {
        if (producerFuture.isCompletedExceptionally()) {
            log.info("[{}] Skipped producer creation after timeout on client side. producerId={}, producerName={}", remoteAddress, producerId, producerName);
            producers.remove(producerId, producerFuture);
            return;
        }
        CompletableFuture<Void> producerQueuedFuture = new CompletableFuture<>();
        Producer producer = new Producer(topic, ServerCnx.this, producerId, producerName, getPrincipal(), isEncrypted, metadata, schemaVersion, epoch, userProvidedProducerName, producerAccessMode, topicEpoch, supportsPartialProducer);
        topic.addProducer(producer, producerQueuedFuture).thenAcceptAsync(newTopicEpoch -> {
            if (isActive()) {
                if (producerFuture.complete(producer)) {
                    log.info("[{}] Created new producer: {}, role: {}", remoteAddress, producer, getPrincipal());
                    commandSender.sendProducerSuccessResponse(requestId, producerName, producer.getLastSequenceId(), producer.getSchemaVersion(), newTopicEpoch, true);
                    if (brokerInterceptor != null) {
                        try {
                            brokerInterceptor.producerCreated(this, producer, metadata);
                        } catch (Throwable t) {
                            log.error("Exception occur when intercept producer created.", t);
                        }
                    }
                    return;
                } else {
                    // The producer's future was completed before by
                    // a close command
                    producer.closeNow(true);
                    log.info("[{}] Cleared producer created after" + " timeout on client side {}", remoteAddress, producer);
                }
            } else {
                producer.closeNow(true);
                log.info("[{}] Cleared producer created after connection was closed: {}", remoteAddress, producer);
                producerFuture.completeExceptionally(new IllegalStateException("Producer created after connection was closed"));
            }
            producers.remove(producerId, producerFuture);
        }, ctx.executor()).exceptionallyAsync(ex -> {
            if (ex.getCause() instanceof BrokerServiceException.TopicMigratedException) {
                getMigratedClusterUrlAsync(service.getPulsar(), topic.getName()).exceptionally(e -> Optional.empty()).thenAcceptAsync(clusterURL -> redirectOrFailMigratedProducerInQueue(requestId, producerId, producerName, topicName, topic, producer, producerFuture, ex, clusterURL), ctx.executor());
                return null;
            } else if (ex.getCause() instanceof BrokerServiceException.ProducerFencedException) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Failed to add producer to topic {}: producerId={}, {}", remoteAddress, topicName, producerId, ex.getCause().getMessage());
                }
            } else {
                log.warn("[{}] Failed to add producer to topic {}: producerId={}, {}", remoteAddress, topicName, producerId, ex.getCause().getMessage());
            }
            producer.closeNow(true);
            if (producerFuture.completeExceptionally(ex)) {
                commandSender.sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(ex), ex.getMessage());
            }
            return null;
        }, ctx.executor());
        producerQueuedFuture.thenRunAsync(() -> {
            // If the producer is queued waiting, we will get an immediate notification
            // that we need to pass to client
            if (isActive()) {
                log.info("[{}] Producer is waiting in queue: {}", remoteAddress, producer);
                commandSender.sendProducerSuccessResponse(requestId, producerName, producer.getLastSequenceId(), producer.getSchemaVersion(), Optional.empty(), false);
                if (brokerInterceptor != null) {
                    brokerInterceptor.producerCreated(this, producer, metadata);
                }
            }
        }, ctx.executor());
    }

    @Override
    protected void handleSend(CommandSend send, ByteBuf headersAndPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void printSendCommandDebug(CommandSend send, ByteBuf headersAndPayload) {
        headersAndPayload.markReaderIndex();
        MessageMetadata msgMetadata = Commands.parseMessageMetadata(headersAndPayload);
        headersAndPayload.resetReaderIndex();
        if (log.isDebugEnabled()) {
            log.debug("[{}] Received send message request. producer: {}:{} {}:{} size: {}," + " partition key is: {}, ordering key is {}, uncompressedSize is {}", remoteAddress, send.getProducerId(), send.getSequenceId(), msgMetadata.getProducerName(), msgMetadata.getSequenceId(), headersAndPayload.readableBytes(), msgMetadata.hasPartitionKey() ? msgMetadata.getPartitionKey() : null, msgMetadata.hasOrderingKey() ? msgMetadata.getOrderingKey() : null, msgMetadata.getUncompressedSize());
        }
    }

    @Override
    protected void handleAck(CommandAck ack) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleFlow(CommandFlow flow) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleRedeliverUnacknowledged(CommandRedeliverUnacknowledgedMessages redeliver) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleUnsubscribe(CommandUnsubscribe unsubscribe) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleSeek(CommandSeek seek) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleCloseProducer(CommandCloseProducer closeProducer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleCloseConsumer(CommandCloseConsumer closeConsumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleGetLastMessageId(CommandGetLastMessageId getLastMessageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void getLargestBatchIndexWhenPossible(Topic topic, Position lastPosition, Position markDeletePosition, int partitionIndex, long requestId, String subscriptionName, boolean readCompacted) {
        PersistentTopic persistentTopic = (PersistentTopic) topic;
        ManagedLedger ml = persistentTopic.getManagedLedger();
        // If it's not pointing to a valid entry, respond messageId of the current position.
        // If the compaction cursor reach the end of the topic, respond messageId from compacted ledger
        CompletableFuture<Position> compactionHorizonFuture = readCompacted ? persistentTopic.getTopicCompactionService().getLastCompactedPosition() : CompletableFuture.completedFuture(null);
        compactionHorizonFuture.whenComplete((compactionHorizon, ex) -> {
            if (ex != null) {
                log.error("Failed to get compactionHorizon.", ex);
                writeAndFlush(Commands.newError(requestId, ServerError.MetadataError, ex.getMessage()));
                return;
            }
            if (lastPosition.getEntryId() == -1 || !ml.getLedgersInfo().containsKey(lastPosition.getLedgerId())) {
                // there is no entry in the original topic
                if (compactionHorizon != null) {
                    // if readCompacted is true, we need to read the last entry from compacted topic
                    handleLastMessageIdFromCompactionService(persistentTopic, requestId, partitionIndex, markDeletePosition);
                } else {
                    // if readCompacted is false, we need to return MessageId.earliest
                    writeAndFlush(Commands.newGetLastMessageIdResponse(requestId, -1, -1, partitionIndex, -1, markDeletePosition.getLedgerId(), markDeletePosition.getEntryId()));
                }
                return;
            }
            if (compactionHorizon != null && lastPosition.compareTo(compactionHorizon) <= 0) {
                handleLastMessageIdFromCompactionService(persistentTopic, requestId, partitionIndex, markDeletePosition);
                return;
            }
            // For a valid position, we read the entry out and parse the batch size from its metadata.
            CompletableFuture<Entry> entryFuture = new CompletableFuture<>();
            ml.asyncReadEntry(lastPosition, new AsyncCallbacks.ReadEntryCallback() {

                @Override
                public void readEntryComplete(Entry entry, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public String toString() {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            }, null);
            CompletableFuture<Integer> batchSizeFuture = entryFuture.thenApply(entry -> {
                MessageMetadata metadata = entry.getMessageMetadata();
                if (metadata == null) {
                    metadata = Commands.parseMessageMetadata(entry.getDataBuffer());
                }
                int batchSize = metadata.getNumMessagesInBatch();
                entry.release();
                return metadata.hasNumMessagesInBatch() ? batchSize : -1;
            });
            batchSizeFuture.whenComplete((batchSize, e) -> {
                if (e != null) {
                    if (e.getCause() instanceof ManagedLedgerException.NonRecoverableLedgerException && readCompacted) {
                        handleLastMessageIdFromCompactionService(persistentTopic, requestId, partitionIndex, markDeletePosition);
                    } else {
                        writeAndFlush(Commands.newError(requestId, ServerError.MetadataError, "Failed to get batch size for entry " + e.getMessage()));
                    }
                } else {
                    int largestBatchIndex = batchSize > 0 ? batchSize - 1 : -1;
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] [{}][{}] Get LastMessageId {} partitionIndex {}", remoteAddress, topic.getName(), subscriptionName, lastPosition, partitionIndex);
                    }
                    writeAndFlush(Commands.newGetLastMessageIdResponse(requestId, lastPosition.getLedgerId(), lastPosition.getEntryId(), partitionIndex, largestBatchIndex, markDeletePosition.getLedgerId(), markDeletePosition.getEntryId()));
                }
            });
        });
    }

    private void handleLastMessageIdFromCompactionService(PersistentTopic persistentTopic, long requestId, int partitionIndex, Position markDeletePosition) {
        persistentTopic.getTopicCompactionService().getLastMessagePosition().thenAccept(position -> writeAndFlush(Commands.newGetLastMessageIdResponse(requestId, position.ledgerId(), position.entryId(), partitionIndex, position.batchIndex(), markDeletePosition.getLedgerId(), markDeletePosition.getEntryId()))).exceptionally(ex -> {
            writeAndFlush(Commands.newError(requestId, ServerError.MetadataError, "Failed to read last entry of the compacted Ledger " + ex.getCause().getMessage()));
            return null;
        });
    }

    private CompletableFuture<Boolean> isNamespaceOperationAllowed(NamespaceName namespaceName, NamespaceOperation operation) {
        if (!service.isAuthorizationEnabled()) {
            return CompletableFuture.completedFuture(true);
        }
        CompletableFuture<Boolean> isProxyAuthorizedFuture;
        if (originalPrincipal != null) {
            isProxyAuthorizedFuture = service.getAuthorizationService().allowNamespaceOperationAsync(namespaceName, operation, originalPrincipal, originalAuthData);
        } else {
            isProxyAuthorizedFuture = CompletableFuture.completedFuture(true);
        }
        CompletableFuture<Boolean> isAuthorizedFuture = service.getAuthorizationService().allowNamespaceOperationAsync(namespaceName, operation, authRole, authenticationData);
        return isProxyAuthorizedFuture.thenCombine(isAuthorizedFuture, (isProxyAuthorized, isAuthorized) -> {
            if (!isProxyAuthorized) {
                log.warn("OriginalRole {} is not authorized to perform operation {} on namespace {}", authenticationRoleLoggingAnonymizer.anonymize(originalPrincipal), operation, namespaceName);
            }
            if (!isAuthorized) {
                log.warn("Role {} is not authorized to perform operation {} on namespace {}", authenticationRoleLoggingAnonymizer.anonymize(authRole), operation, namespaceName);
            }
            return isProxyAuthorized && isAuthorized;
        });
    }

    @Override
    protected void handleGetTopicsOfNamespace(CommandGetTopicsOfNamespace commandGetTopicsOfNamespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void internalHandleGetTopicsOfNamespace(String namespace, NamespaceName namespaceName, long requestId, CommandGetTopicsOfNamespace.Mode mode, Optional<String> topicsPattern, Optional<String> topicsHash, Map<String, String> properties, Semaphore lookupSemaphore) {
        BooleanSupplier isPermitRequestCancelled = () -> !ctx().channel().isActive();
        TopicListSizeResultCache.ResultHolder listSizeHolder = service.getTopicListSizeResultCache().getTopicListSize(namespaceName.toString(), mode);
        listSizeHolder.getSizeAsync().thenAccept(initialSize -> {
            maxTopicListInFlightLimiter.withAcquiredPermits(initialSize, AsyncDualMemoryLimiter.LimitType.HEAP_MEMORY, isPermitRequestCancelled, initialPermits -> {
                return getBrokerService().pulsar().getNamespaceService().getListOfUserTopicsByProperties(namespaceName, mode, properties).thenCompose(topics -> {
                    long actualSize = TopicListMemoryLimiter.estimateTopicListSize(topics);
                    listSizeHolder.updateSize(actualSize);
                    return maxTopicListInFlightLimiter.withUpdatedPermits(initialPermits, actualSize, isPermitRequestCancelled, permits -> {
                        boolean filterTopics = false;
                        // filter system topic
                        List<String> filteredTopics = topics;
                        if (enableSubscriptionPatternEvaluation && topicsPattern.isPresent()) {
                            if (topicsPattern.get().length() <= maxSubscriptionPatternLength) {
                                filterTopics = true;
                                filteredTopics = TopicList.filterTopics(filteredTopics, topicsPattern.get(), topicsPatternImplementation);
                            } else {
                                log.info("[{}] Subscription pattern provided [{}] was longer " + "than maximum {}.", remoteAddress, topicsPattern.get(), maxSubscriptionPatternLength);
                            }
                        }
                        String hash = TopicList.calculateHash(filteredTopics);
                        boolean hashUnchanged = topicsHash.isPresent() && topicsHash.get().equals(hash);
                        if (hashUnchanged) {
                            filteredTopics = Collections.emptyList();
                        }
                        if (log.isDebugEnabled()) {
                            log.debug("[{}] Received CommandGetTopicsOfNamespace for namespace " + "[//{}] by {}, size:{}", remoteAddress, namespace, requestId, topics.size());
                        }
                        return commandSender.sendGetTopicsOfNamespaceResponse(filteredTopics, hash, filterTopics, !hashUnchanged, requestId, ex -> {
                            log.warn("[{}] Failed to acquire direct memory permits for " + "GetTopicsOfNamespace: {}", remoteAddress, ex.getMessage());
                            commandSender.sendErrorResponse(requestId, ServerError.TooManyRequests, "Cannot acquire permits for direct memory");
                            return CompletableFuture.completedFuture(null);
                        });
                    }, t -> {
                        log.warn("[{}] Failed to acquire heap memory permits for " + "GetTopicsOfNamespace: {}", remoteAddress, t.getMessage());
                        writeAndFlush(Commands.newError(requestId, ServerError.TooManyRequests, "Failed due to heap memory limit exceeded"));
                        return CompletableFuture.completedFuture(null);
                    });
                }).whenComplete((__, ___) -> {
                    lookupSemaphore.release();
                }).exceptionally(ex -> {
                    log.warn("[{}] Error GetTopicsOfNamespace for namespace [//{}] by {}", remoteAddress, namespace, requestId);
                    listSizeHolder.resetIfInitializing();
                    commandSender.sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(new ServerMetadataException(ex)), ex.getMessage());
                    return null;
                });
            }, t -> {
                log.warn("[{}] Failed to acquire initial heap memory permits for GetTopicsOfNamespace: {}", remoteAddress, t.getMessage());
                listSizeHolder.resetIfInitializing();
                writeAndFlush(Commands.newError(requestId, ServerError.TooManyRequests, "Failed due to heap memory limit exceeded"));
                lookupSemaphore.release();
                return CompletableFuture.completedFuture(null);
            });
        });
    }

    @Override
    protected void handleGetSchema(CommandGetSchema commandGetSchema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleGetOrCreateSchema(CommandGetOrCreateSchema commandGetOrCreateSchema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleTcClientConnectRequest(CommandTcClientConnectRequest command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean checkTransactionEnableAndSendError(long requestId) {
        if (!service.getPulsar().getConfig().isTransactionCoordinatorEnabled()) {
            BrokerServiceException.NotAllowedException ex = new BrokerServiceException.NotAllowedException("Transactions are not enabled.");
            commandSender.sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(ex), ex.getMessage());
            return false;
        } else {
            return true;
        }
    }

    private Throwable handleTxnException(Throwable ex, String op, long requestId) {
        Throwable cause = FutureUtil.unwrapCompletionException(ex);
        if (cause instanceof CoordinatorException.CoordinatorNotFoundException) {
            if (log.isDebugEnabled()) {
                log.debug("The Coordinator was not found for the request {}", op);
            }
            return cause;
        }
        if (cause instanceof ManagedLedgerException.ManagedLedgerFencedException) {
            if (log.isDebugEnabled()) {
                log.debug("Throw a CoordinatorNotFoundException to client " + "with the message got from a ManagedLedgerFencedException for the request {}", op);
            }
            return new CoordinatorException.CoordinatorNotFoundException(cause.getMessage());
        }
        log.error("Send response error for {} request {}.", op, requestId, cause);
        return cause;
    }

    @Override
    protected void handleNewTxn(CommandNewTxn command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleAddPartitionToTxn(CommandAddPartitionToTxn command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> failedFutureTxnNotOwned(TxnID txnID) {
        String msg = String.format("Client (%s) is neither the owner of the transaction %s nor a super user", getPrincipal(), txnID);
        log.warn("[{}] {}", remoteAddress, msg);
        return CompletableFuture.failedFuture(new CoordinatorException.TransactionNotFoundException(msg));
    }

    private CompletableFuture<Void> failedFutureTxnTcNotAllowed(TxnID txnID) {
        String msg = String.format("TC client (%s) is not a super user, and is not allowed to operate on transaction %s", getPrincipal(), txnID);
        log.warn("[{}] {}", remoteAddress, msg);
        return CompletableFuture.failedFuture(new CoordinatorException.TransactionNotFoundException(msg));
    }

    @Override
    protected void handleEndTxn(CommandEndTxn command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Boolean> isSuperUser() {
        assert ctx.executor().inEventLoop();
        if (service.isAuthenticationEnabled() && service.isAuthorizationEnabled()) {
            CompletableFuture<Boolean> isAuthRoleAuthorized = service.getAuthorizationService().isSuperUser(authRole, authenticationData);
            if (originalPrincipal != null) {
                CompletableFuture<Boolean> isOriginalPrincipalAuthorized = service.getAuthorizationService().isSuperUser(originalPrincipal, originalAuthData != null ? originalAuthData : authenticationData);
                return isOriginalPrincipalAuthorized.thenCombine(isAuthRoleAuthorized, (originalPrincipal, authRole) -> originalPrincipal && authRole);
            } else {
                return isAuthRoleAuthorized;
            }
        } else {
            return CompletableFuture.completedFuture(true);
        }
    }

    private CompletableFuture<Boolean> verifyTxnOwnership(TxnID txnID) {
        assert ctx.executor().inEventLoop();
        return service.pulsar().getTransactionMetadataStoreService().verifyTxnOwnership(txnID, getPrincipal()).thenComposeAsync(isOwner -> {
            if (isOwner) {
                return CompletableFuture.completedFuture(true);
            }
            if (service.isAuthenticationEnabled() && service.isAuthorizationEnabled()) {
                return isSuperUser();
            } else {
                return CompletableFuture.completedFuture(false);
            }
        }, ctx.executor());
    }

    @Override
    protected void handleEndTxnOnPartition(CommandEndTxnOnPartition command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleEndTxnOnSubscription(CommandEndTxnOnSubscription command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<SchemaVersion> tryAddSchema(Topic topic, SchemaData schema) {
        if (schema != null) {
            return topic.addSchema(schema);
        } else {
            return topic.hasSchema().thenCompose((hasSchema) -> {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] {} configured with schema {}", remoteAddress, topic.getName(), hasSchema);
                }
                CompletableFuture<SchemaVersion> result = new CompletableFuture<>();
                if (hasSchema && (schemaValidationEnforced || topic.getSchemaValidationEnforced())) {
                    result.completeExceptionally(new IncompatibleSchemaException("Producers cannot connect or send message without a schema to topics with a schema" + "when SchemaValidationEnforced is enabled"));
                } else {
                    result.complete(SchemaVersion.Empty);
                }
                return result;
            });
        }
    }

    @Override
    protected void handleAddSubscriptionToTxn(CommandAddSubscriptionToTxn command) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleCommandWatchTopicList(CommandWatchTopicList commandWatchTopicListParam) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void handleCommandWatchTopicListClose(CommandWatchTopicListClose commandWatchTopicListClose) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected boolean isHandshakeCompleted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ChannelHandlerContext ctx() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void interceptCommand(BaseCommand command) throws InterceptException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void closeProducer(Producer producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void closeProducer(Producer producer, Optional<BrokerLookupData> assignedBrokerLookupData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private LookupData getLookupData(BrokerLookupData lookupData) {
        LookupOptions.LookupOptionsBuilder builder = LookupOptions.builder();
        if (StringUtils.isNotBlank((listenerName))) {
            builder.advertisedListenerName(listenerName);
        }
        try {
            return lookupData.toLookupResult(builder.build()).getLookupData();
        } catch (PulsarServerException e) {
            log.error("Failed to get lookup data", e);
            throw new RuntimeException(e);
        }
    }

    private void closeProducer(long producerId, long epoch, Optional<BrokerLookupData> assignedBrokerLookupData) {
        if (getRemoteEndpointProtocolVersion() >= v5.getValue()) {
            assignedBrokerLookupData.ifPresentOrElse(lookup -> {
                LookupData lookupData = getLookupData(lookup);
                writeAndFlush(Commands.newCloseProducer(producerId, -1L, lookupData.getBrokerUrl(), lookupData.getBrokerUrlTls()));
            }, () -> writeAndFlush(Commands.newCloseProducer(producerId, -1L)));
            // The client does not necessarily know that the producer is closed, but the connection is still
            // active, and there could be messages in flight already. We want to ignore these messages for a time
            // because they are expected. Once the interval has passed, the client should have received the
            // CloseProducer command and should not send any additional messages until it sends a create Producer
            // command.
            recentlyClosedProducers.put(producerId, epoch);
            ctx.executor().schedule(() -> {
                recentlyClosedProducers.remove(producerId, epoch);
            }, service.getKeepAliveIntervalSeconds(), TimeUnit.SECONDS);
        } else {
            close();
        }
    }

    @Override
    public void closeConsumer(Consumer consumer, Optional<BrokerLookupData> assignedBrokerLookupData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void closeConsumer(long consumerId, Optional<BrokerLookupData> assignedBrokerLookupData) {
        if (getRemoteEndpointProtocolVersion() >= v5.getValue()) {
            assignedBrokerLookupData.ifPresentOrElse(lookup -> {
                LookupData lookupData = getLookupData(lookup);
                writeCloseConsumerAndCloseConnectionOnFailure(Commands.newCloseConsumer(consumerId, -1L, lookupData.getBrokerUrl(), lookupData.getBrokerUrlTls()), consumerId);
            }, () -> writeCloseConsumerAndCloseConnectionOnFailure(Commands.newCloseConsumer(consumerId, -1L, null, null), consumerId));
        } else {
            close();
        }
    }

    private void writeCloseConsumerAndCloseConnectionOnFailure(ByteBuf cmd, long consumerId) {
        ctx.writeAndFlush(cmd).addListener(future -> {
            if (!future.isSuccess()) {
                log.warn("[{}] Forcing connection to close since cannot send close consumer command for consumer {}", remoteAddress, consumerId, future.cause());
                close();
            }
        });
    }

    protected void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SocketAddress clientAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void removedConsumer(Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void removedProducer(Producer producer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void safelyRemoveProducer(Producer producer) {
        long producerId = producer.getProducerId();
        if (log.isDebugEnabled()) {
            log.debug("[{}] Removed producer: producerId={}, producer={}", remoteAddress, producerId, producer);
        }
        CompletableFuture<Producer> future = producers.get(producerId);
        if (future != null) {
            future.whenCompleteAsync((producer2, exception) -> {
                if (exception != null || producer2 == producer) {
                    producers.remove(producerId, future);
                }
            }, ctx.executor());
        }
    }

    private void safelyRemoveConsumer(Consumer consumer) {
        long consumerId = consumer.consumerId();
        if (log.isDebugEnabled()) {
            log.debug("[{}] Removed consumer: consumerId={}, consumer={}", remoteAddress, consumerId, consumer);
        }
        CompletableFuture<Consumer> future = consumers.get(consumerId);
        if (future != null) {
            future.whenCompleteAsync((consumer2, exception) -> {
                if (exception != null || consumer2 == consumer) {
                    consumers.remove(consumerId, future);
                }
            }, ctx.executor());
        }
    }

    @Override
    public boolean isActive() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isWritable() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // handle throttling based on pending send requests in the same connection
    // or the pending publish bytes
    private void increasePendingSendRequestsAndPublishBytes(int msgSize) {
        if (++pendingSendRequest == maxPendingSendRequests) {
            throttleTracker.markThrottled(ThrottleType.ConnectionMaxPendingPublishRequestsExceeded);
        }
        PendingBytesPerThreadTracker.getInstance().incrementPublishBytes(msgSize, maxPendingBytesPerThread);
    }

    void increasePublishLimitedTimesForTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void completedSendOperation(boolean isNonPersistentTopic, int msgSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T> ServerError getErrorCode(CompletableFuture<T> future) {
        return getErrorCodeWithErrorLog(future, false, null);
    }

    private <T> ServerError getErrorCodeWithErrorLog(CompletableFuture<T> future, boolean logIfError, String errorMessageIfLog) {
        ServerError error = ServerError.UnknownError;
        try {
            future.getNow(null);
        } catch (Exception e) {
            if (e.getCause() instanceof BrokerServiceException) {
                error = BrokerServiceException.getClientErrorCode(e.getCause());
            }
            if (logIfError) {
                String finalErrorMessage = StringUtils.isNotBlank(errorMessageIfLog) ? errorMessageIfLog : "Unknown Error";
                log.error(finalErrorMessage, e);
            }
        }
        return error;
    }

    private void disableTcpNoDelayIfNeeded(String topic, String producerName) {
        if (producerName != null && producerName.startsWith(replicatorPrefix)) {
            // Re-enable nagle algorithm on connections used for replication purposes
            try {
                if (ctx.channel().config().getOption(ChannelOption.TCP_NODELAY)) {
                    ctx.channel().config().setOption(ChannelOption.TCP_NODELAY, false);
                }
            } catch (Throwable t) {
                log.warn("[{}] [{}] Failed to remove TCP no-delay property on client cnx {}", topic, producerName, this.toString());
            }
        }
    }

    private TopicName validateTopicName(String topic, long requestId, Object requestCommand) {
        try {
            return TopicName.get(topic);
        } catch (Throwable t) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Failed to parse topic name '{}'", remoteAddress, topic, t);
            }
            if (requestCommand instanceof CommandLookupTopic) {
                writeAndFlush(Commands.newLookupErrorResponse(ServerError.InvalidTopicName, "Invalid topic name: " + t.getMessage(), requestId));
            } else if (requestCommand instanceof CommandPartitionedTopicMetadata) {
                writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.InvalidTopicName, "Invalid topic name: " + t.getMessage(), requestId));
            } else {
                writeAndFlush(Commands.newError(requestId, ServerError.InvalidTopicName, "Invalid topic name: " + t.getMessage()));
            }
            return null;
        }
    }

    public ByteBufPair newMessageAndIntercept(long consumerId, long ledgerId, long entryId, int partition, int redeliveryCount, ByteBuf metadataAndPayload, long[] ackSet, String topic, long epoch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(ServerCnx.class);

    public State getState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SocketAddress getRemoteAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BrokerService getBrokerService() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getRole() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Promise<Void> newPromise() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public HAProxyMessage getHAProxyMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasHAProxyMessage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean hasConsumer(long consumerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isBatchMessageCompatibleVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean supportsAuthenticationRefresh() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean supportBrokerMetadata() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean supportsPartialProducer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getClientVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getProxyVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isPreciseDispatcherFlowControl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthenticationState getAuthState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public AuthenticationDataSource getAuthenticationData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getPrincipal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthenticationProvider getAuthenticationProvider() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getAuthRole() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getAuthMethod() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ConcurrentLongHashMap<CompletableFuture<Consumer>> getConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ConcurrentLongHashMap<CompletableFuture<Producer>> getProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarCommandSender getCommandSender() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void execute(Runnable runnable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String clientSourceAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String clientSourceAddressAndPort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Optional<Boolean>> connectionCheckInProgress;

    @Override
    public CompletableFuture<Optional<Boolean>> checkConnectionLiveness() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void messageReceived(BaseCommand cmd) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void logAuthException(SocketAddress remoteAddress, String operation, String principal, Optional<TopicName> topic, Throwable ex) {
        String topicString = topic.map(t -> ", topic=" + t.toString()).orElse("");
        Throwable actEx = FutureUtil.unwrapCompletionException(ex);
        if (actEx instanceof AuthenticationException) {
            log.info("[{}] Failed to authenticate: operation={}, principal={}{}, reason={}", remoteAddress, operation, principal, topicString, actEx.getMessage());
            return;
        } else if (actEx instanceof WebApplicationException restException) {
            // Do not print error log if users tries to access a not found resource.
            if (restException.getResponse().getStatus() == Response.Status.NOT_FOUND.getStatusCode()) {
                log.info("[{}] Trying to authenticate for a topic which under a namespace not exists: operation={}," + " principal={}{}, reason: {}", remoteAddress, operation, principal, topicString, actEx.getMessage());
                return;
            }
        }
        log.error("[{}] Error trying to authenticate: operation={}, principal={}{}", remoteAddress, operation, principal, topicString, ex);
    }

    private static void logNamespaceNameAuthException(SocketAddress remoteAddress, String operation, String principal, Optional<NamespaceName> namespaceName, Throwable ex) {
        String namespaceNameString = namespaceName.map(t -> ", namespace=" + t.toString()).orElse("");
        if (ex instanceof AuthenticationException) {
            log.info("[{}] Failed to authenticate: operation={}, principal={}{}, reason={}", remoteAddress, operation, principal, namespaceNameString, ex.getMessage());
        } else {
            log.error("[{}] Error trying to authenticate: operation={}, principal={}{}", remoteAddress, operation, principal, namespaceNameString, ex);
        }
    }

    public boolean hasProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected String getOriginalPrincipal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected AuthenticationDataSource getAuthData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected AuthenticationDataSource getOriginalAuthData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected AuthenticationState getOriginalAuthState() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected void setAuthRole(String authRole) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void setAuthState(AuthenticationState authState) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
