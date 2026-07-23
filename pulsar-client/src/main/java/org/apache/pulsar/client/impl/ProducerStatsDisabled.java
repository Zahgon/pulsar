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

public class ProducerStatsDisabled implements ProducerStatsRecorder {

    private static final long serialVersionUID = 1L;

    static final ProducerStatsRecorder INSTANCE = new ProducerStatsDisabled();

    @Override
    public void incrementSendFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrementSendFailed(long numMsgs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrementNumAcksReceived(long latencyNs) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateNumMsgsSent(long numMsgs, long totalMsgsSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cancelStatsTimeout() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumMsgsSent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumBytesSent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumSendFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumAcksReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalMsgsSent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalBytesSent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalSendFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getTotalAcksReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getSendMsgsRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getSendBytesRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getSendLatencyMillis50pct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getSendLatencyMillis75pct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getSendLatencyMillis95pct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getSendLatencyMillis99pct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getSendLatencyMillis999pct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getSendLatencyMillisMax() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getPendingQueueSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
