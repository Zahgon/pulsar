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

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiter;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.MessageMetadata;

public interface Dispatcher {

    CompletableFuture<Void> addConsumer(Consumer consumer);

    void removeConsumer(Consumer consumer) throws BrokerServiceException;

    /**
     * Indicates that this consumer is now ready to receive more messages.
     *
     * @param consumer
     */
    void consumerFlow(Consumer consumer, int additionalNumberOfMessages);

    boolean isConsumerConnected();

    List<Consumer> getConsumers();

    boolean canUnsubscribe(Consumer consumer);

    default CompletableFuture<Void> close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> close(boolean disconnectClients, Optional<BrokerLookupData> assignedBrokerLookupData);

    boolean isClosed();

    /**
     * Disconnect active consumers.
     */
    CompletableFuture<Void> disconnectActiveConsumers(boolean isResetCursor);

    default CompletableFuture<Void> disconnectAllConsumers(boolean isResetCursor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default CompletableFuture<Void> disconnectAllConsumers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Void> disconnectAllConsumers(boolean isResetCursor, Optional<BrokerLookupData> assignedBrokerLookupData);

    void resetCloseFuture();

    /**
     * mark dispatcher open to serve new incoming requests.
     */
    void reset();

    SubType getType();

    void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch);

    void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions);

    void addUnAckedMessages(int unAckMessages);

    RedeliveryTracker getRedeliveryTracker();

    default Optional<DispatchRateLimiter> getRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void updateRateLimiter() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default boolean initializeDispatchRateLimiterIfNeeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default boolean trackDelayedDelivery(long ledgerId, long entryId, MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getNumberOfDelayedMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default CompletableFuture<Void> clearDelayedMessages() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void cursorIsReset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void markDeletePositionMoveForward() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default boolean checkAndUnblockIfStuck() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void afterAckMessages(Throwable exOfDeletion, Object ctxOfDeletion) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default boolean checkAndResumeIfPaused() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getFilterProcessedMsgCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getFilterAcceptedMsgCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getFilterRejectedMsgCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getFilterRescheduledMsgCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getDispatchThrottledMsgEventsBySubscriptionLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getDispatchThrottledBytesBySubscriptionLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getDispatchThrottledMsgEventsByTopicLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getDispatchThrottledBytesEventsByTopicLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getDispatchThrottledMsgEventsByBrokerLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default long getDispatchThrottledBytesEventsByBrokerLimit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
