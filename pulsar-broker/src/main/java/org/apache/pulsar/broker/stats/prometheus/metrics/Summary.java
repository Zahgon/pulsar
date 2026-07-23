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
package org.apache.pulsar.broker.stats.prometheus.metrics;

import io.prometheus.client.Collector;
import io.prometheus.client.SimpleCollector;
import io.prometheus.client.SummaryMetricFamily;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class Summary extends SimpleCollector<Summary.Child> implements Collector.Describable {

    private static final List<DataSketchesSummaryLogger> LOGGERS = new ArrayList<>();

    public static class Builder extends SimpleCollector.Builder<Builder, Summary> {

        private final List<Double> quantiles = new ArrayList<>();

        public Builder quantile(double quantile) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Summary create() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static class Child {

        private final DataSketchesSummaryLogger logger;

        private final List<Double> quantiles;

        public Child(List<Double> quantiles) {
            this.quantiles = quantiles;
            this.logger = new DataSketchesSummaryLogger();
            synchronized (LOGGERS) {
                if (!quantiles.isEmpty()) {
                    LOGGERS.add(logger);
                }
            }
        }

        public void observe(long eventLatency, TimeUnit unit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static Builder build(String name, String help) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Builder build() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private final List<Double> quantiles;

    private Summary(Builder builder) {
        super(builder);
        this.quantiles = builder.quantiles;
        this.clear();
    }

    @Override
    protected Child newChild() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void observe(long eventLatency, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void rotateLatencyCollection() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<MetricFamilySamples> collect() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<MetricFamilySamples> describe() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
