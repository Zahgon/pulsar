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

import io.netty.util.Timeout;
import java.util.Map;
import java.util.Optional;
import org.apache.pulsar.client.api.ConsumerStats;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.ProducerStats;

public class ConsumerStatsDisabled implements ConsumerStatsRecorder {

    private static final long serialVersionUID = 1L;

    static final ConsumerStatsRecorder INSTANCE = new ConsumerStatsDisabled();

    @Override
    public void updateNumMsgsReceived(Message<?> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrementNumReceiveFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrementNumBatchReceiveFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrementNumAcksSent(long numAcks) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrementNumAcksFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumMsgsReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumBytesReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumAcksSent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumAcksFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumReceiveFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumBatchReceiveFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalMsgsReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalBytesReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalReceivedFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotaBatchReceivedFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalAcksSent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalAcksFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Integer getMsgNumInReceiverQueue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<Long, Integer> getMsgNumInSubReceiverQueue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerStats getDeadLetterProducerStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ProducerStats getRetryLetterProducerStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getRateMsgsReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getRateBytesReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Timeout> getStatTimeout() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateCumulativeStats(ConsumerStats stats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setDeadLetterProducerStats(ProducerStats producerStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setRetryLetterProducerStats(ProducerStats producerStats) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
