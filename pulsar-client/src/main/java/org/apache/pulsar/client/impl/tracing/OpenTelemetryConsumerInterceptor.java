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
package org.apache.pulsar.client.impl.tracing;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.propagation.TextMapPropagator;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.api.TraceableMessageId;
import org.apache.pulsar.client.impl.ConsumerBase;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * OpenTelemetry consumer interceptor that creates spans for message consumption.
 * <p>
 * This interceptor automatically retrieves the Tracer from the client's InstrumentProvider,
 * ensuring consistent OpenTelemetry configuration across the client.
 * <p>
 * <b>Span Storage Strategy:</b>
 * <ul>
 *   <li><b>Shared/Key_Shared subscriptions:</b> Spans are attached directly to {@link TraceableMessageId}
 *       instances with zero map overhead.</li>
 *   <li><b>Failover/Exclusive subscriptions:</b> A nested map is initialized eagerly to track message IDs
 *       and their spans in sorted order. This is necessary because cumulative ack must end spans
 *       for all messages up to the acked position.</li>
 * </ul>
 * <p>
 * <b>Multi-Topic Consumer Support:</b><br>
 * For {@link org.apache.pulsar.client.impl.MultiTopicsConsumerImpl} and pattern-based consumers, cumulative
 * acknowledgment only affects messages from the same topic partition. The interceptor uses a nested
 * map structure (topic partition → message IDs) and {@link TopicMessageId#getOwnerTopic()} to ensure
 * spans are only ended for messages from the acknowledged topic partition.
 */
public class OpenTelemetryConsumerInterceptor<T> implements ConsumerInterceptor<T> {

    private static final Logger log = LoggerFactory.getLogger(OpenTelemetryConsumerInterceptor.class);

    private Tracer tracer;

    private TextMapPropagator propagator;

    private String topic;

    private String subscription;

    private boolean initialized = false;

    /**
     * Used for cumulative acknowledgment support (Failover/Exclusive subscriptions).
     * Outer map: topic partition -> (message ID -> span)
     * Inner ConcurrentSkipListMap maintains sorted order for efficient range operations.
     * Initialized eagerly for Failover/Exclusive subscriptions.
     * <p>
     * The nested structure is necessary for multi-topic consumers where a single interceptor
     * instance handles messages from multiple topic partitions. Cumulative ack only affects
     * messages from the same topic partition.
     */
    private volatile Map<String, ConcurrentSkipListMap<MessageIdAdv, Span>> messageSpansByTopic;

    public OpenTelemetryConsumerInterceptor() {
        // Tracer and propagator will be initialized in beforeConsume when we have access to the consumer
    }

    /**
     * Get the topic key for a message ID.
     * For TopicMessageId, returns the owner topic. Otherwise returns the consumer's topic.
     */
    private String getTopicKey(MessageId messageId) {
        if (messageId instanceof TopicMessageId) {
            return ((TopicMessageId) messageId).getOwnerTopic();
        }
        return topic != null ? topic : "";
    }

    /**
     * Initialize the tracer from the consumer's client.
     * This is called lazily on the first message.
     */
    private void initializeIfNeeded(Consumer<T> consumer) {
        if (!initialized && consumer instanceof ConsumerBase<?> consumerBase) {
            PulsarClientImpl client = consumerBase.getClient();
            InstrumentProvider instrumentProvider = client.instrumentProvider();
            this.tracer = instrumentProvider.getTracer();
            this.propagator = GlobalOpenTelemetry.getPropagators().getTextMapPropagator();
            this.initialized = true;
            if (consumerBase.getConf().getSubscriptionType() == SubscriptionType.Exclusive || consumerBase.getConf().getSubscriptionType() == SubscriptionType.Failover) {
                ensureMapInitialized();
            }
        }
    }

    /**
     * Ensure the map is initialized for cumulative acknowledgment support.
     * This is called when we detect cumulative ack is being used.
     */
    private void ensureMapInitialized() {
        if (messageSpansByTopic == null) {
            messageSpansByTopic = new ConcurrentHashMap<>();
            log.debug("Initialized message spans map for cumulative acknowledgment support");
        }
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Message<T> beforeConsume(Consumer<T> consumer, Message<T> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onAcknowledge(Consumer<T> consumer, MessageId messageId, Throwable exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onAcknowledgeCumulative(Consumer<T> consumer, MessageId messageId, Throwable exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onNegativeAcksSend(Consumer<T> consumer, Set<MessageId> messageIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onAckTimeoutSend(Consumer<T> consumer, Set<MessageId> messageIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
