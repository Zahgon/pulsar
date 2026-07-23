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
package org.apache.pulsar.metrics.prometheus.bookkeeper;

import com.yahoo.sketches.quantiles.DoublesSketch;
import com.yahoo.sketches.quantiles.DoublesSketchBuilder;
import com.yahoo.sketches.quantiles.DoublesUnion;
import com.yahoo.sketches.quantiles.DoublesUnionBuilder;
import io.netty.util.concurrent.FastThreadLocal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.StampedLock;
import org.apache.bookkeeper.stats.OpStatsData;
import org.apache.bookkeeper.stats.OpStatsLogger;

/**
 * OpStatsLogger implementation that uses DataSketches library to calculate the approximated latency quantiles.
 */
public class DataSketchesOpStatsLogger implements OpStatsLogger {

    /*
     * Use 2 rotating thread local accessor so that we can safely swap them.
     */
    private volatile ThreadLocalAccessor current;

    private volatile ThreadLocalAccessor replacement;

    /*
     * These are the sketches where all the aggregated results are published.
     */
    private volatile DoublesSketch successResult;

    private volatile DoublesSketch failResult;

    private final LongAdder successCountAdder = new LongAdder();

    private final LongAdder failCountAdder = new LongAdder();

    private final LongAdder successSumAdder = new LongAdder();

    private final LongAdder failSumAdder = new LongAdder();

    private Map<String, String> labels;

    // used for lazy registration for thread scoped metrics
    private boolean threadInitialized;

    public DataSketchesOpStatsLogger(Map<String, String> labels) {
        this.current = new ThreadLocalAccessor();
        this.replacement = new ThreadLocalAccessor();
        this.labels = labels;
    }

    @Override
    public void registerFailedEvent(long eventLatency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void registerSuccessfulEvent(long eventLatency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void registerSuccessfulValue(long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void registerFailedValue(long value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OpStatsData toOpStatsData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void rotateLatencyCollection() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCount(boolean success) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getSum(boolean success) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getQuantileValue(boolean success, double quantile) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, String> getLabels() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isThreadInitialized() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void initializeThread(Map<String, String> labels) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class LocalData {

        private final DoublesSketch successSketch = new DoublesSketchBuilder().build();

        private final DoublesSketch failSketch = new DoublesSketchBuilder().build();

        private final StampedLock lock = new StampedLock();
    }

    private static class ThreadLocalAccessor {

        private final Map<LocalData, Boolean> map = new ConcurrentHashMap<>();

        private final FastThreadLocal<LocalData> localData = new FastThreadLocal<LocalData>() {

            @Override
            protected LocalData initialValue() throws Exception {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            protected void onRemoval(LocalData value) throws Exception {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
