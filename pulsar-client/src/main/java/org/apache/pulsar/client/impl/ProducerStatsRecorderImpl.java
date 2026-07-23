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

import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.yahoo.sketches.quantiles.DoublesSketch;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import java.io.IOException;
import java.text.DecimalFormat;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.apache.pulsar.client.api.ProducerStats;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ProducerStatsRecorderImpl implements ProducerStatsRecorder {

    private static final long serialVersionUID = 1L;

    private transient TimerTask stat;

    private transient Timeout statTimeout;

    private transient ProducerImpl<?> producer;

    private transient PulsarClientImpl pulsarClient;

    private long oldTime;

    private long statsIntervalSeconds;

    private final LongAdder numMsgsSent;

    private final LongAdder numBytesSent;

    private final LongAdder numSendFailed;

    private final LongAdder numAcksReceived;

    private final LongAdder totalMsgsSent;

    private final LongAdder totalBytesSent;

    private final LongAdder totalSendFailed;

    private final LongAdder totalAcksReceived;

    private static final DecimalFormat DEC = new DecimalFormat("0.000");

    private static final DecimalFormat THROUGHPUT_FORMAT = new DecimalFormat("0.00");

    private final transient DoublesSketch ds;

    private final transient DoublesSketch batchSizeDs;

    private final transient DoublesSketch msgSizeDs;

    private volatile double sendMsgsRate;

    private volatile double sendBytesRate;

    private volatile double[] latencyPctValues = new double[PERCENTILES.length];

    private volatile double[] batchSizePctValues = new double[PERCENTILES.length];

    private volatile double[] msgSizePctValues = new double[PERCENTILES.length];

    private static final double[] PERCENTILES = { 0.5, 0.75, 0.95, 0.99, 0.999, 1.0 };

    public ProducerStatsRecorderImpl() {
        numMsgsSent = new LongAdder();
        numBytesSent = new LongAdder();
        numSendFailed = new LongAdder();
        numAcksReceived = new LongAdder();
        totalMsgsSent = new LongAdder();
        totalBytesSent = new LongAdder();
        totalSendFailed = new LongAdder();
        totalAcksReceived = new LongAdder();
        ds = DoublesSketch.builder().build(256);
        batchSizeDs = DoublesSketch.builder().build(256);
        msgSizeDs = DoublesSketch.builder().build(256);
    }

    public ProducerStatsRecorderImpl(PulsarClientImpl pulsarClient, ProducerConfigurationData conf, ProducerImpl<?> producer) {
        this.pulsarClient = pulsarClient;
        this.statsIntervalSeconds = pulsarClient.getConfiguration().getStatsIntervalSeconds();
        this.producer = producer;
        numMsgsSent = new LongAdder();
        numBytesSent = new LongAdder();
        numSendFailed = new LongAdder();
        numAcksReceived = new LongAdder();
        totalMsgsSent = new LongAdder();
        totalBytesSent = new LongAdder();
        totalSendFailed = new LongAdder();
        totalAcksReceived = new LongAdder();
        ds = DoublesSketch.builder().build(256);
        batchSizeDs = DoublesSketch.builder().build(256);
        msgSizeDs = DoublesSketch.builder().build(256);
        init(conf);
    }

    private void init(ProducerConfigurationData conf) {
        ObjectWriter w = ObjectMapperFactory.getMapperWithIncludeAlways().writer().without(SerializationFeature.FAIL_ON_EMPTY_BEANS);
        try {
            log.info("Starting Pulsar producer perf with config: {}", w.writeValueAsString(conf));
            log.info("Pulsar client config: {}", w.writeValueAsString(pulsarClient.getConfiguration()));
        } catch (IOException e) {
            log.error("Failed to dump config info", e);
        }
        stat = (timeout) -> {
            if (timeout.isCancelled()) {
                return;
            }
            try {
                updateStats();
            } catch (Exception e) {
                log.error("[{}] [{}]: {}", producer.getTopic(), producer.getProducerName(), e.getMessage());
            } finally {
                // schedule the next stat info
                statTimeout = pulsarClient.timer().newTimeout(stat, statsIntervalSeconds, TimeUnit.SECONDS);
            }
        };
        oldTime = System.nanoTime();
        statTimeout = pulsarClient.timer().newTimeout(stat, statsIntervalSeconds, TimeUnit.SECONDS);
    }

    Timeout getStatTimeout() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void updateStats() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void updateNumMsgsSent(long numMsgs, long totalMsgsSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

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

    void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void updateCumulativeStats(ProducerStats stats) {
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

    public long getTotalMsgsSent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalBytesSent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalSendFailed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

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

    public void cancelStatsTimeout() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(ProducerStatsRecorderImpl.class);
}
