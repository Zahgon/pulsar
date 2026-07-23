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
package org.apache.pulsar.functions.instance.stats;

import com.google.common.collect.EvictingQueue;
import com.google.common.util.concurrent.RateLimiter;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Summary;
import java.util.Arrays;
import java.util.concurrent.ScheduledExecutorService;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.functions.proto.InstanceCommunication;

/**
 * Function stats.
 */
@Slf4j
@Getter
@Setter
public class FunctionStatsManager extends ComponentStatsManager {

    public static final String PULSAR_FUNCTION_METRICS_PREFIX = "pulsar_function_";

    /**
     * Declare metric names. *
     */
    public static final String PROCESSED_SUCCESSFULLY_TOTAL = "processed_successfully_total";

    public static final String SYSTEM_EXCEPTIONS_TOTAL = "system_exceptions_total";

    public static final String USER_EXCEPTIONS_TOTAL = "user_exceptions_total";

    public static final String SOURCE_EXCEPTIONS_TOTAL = "source_exceptions_total";

    public static final String SINK_EXCEPTIONS_TOTAL = "sink_exceptions_total";

    public static final String PROCESS_LATENCY_MS = "process_latency_ms";

    public static final String LAST_INVOCATION = "last_invocation";

    public static final String RECEIVED_TOTAL = "received_total";

    public static final String PROCESSED_SUCCESSFULLY_TOTAL_1min = "processed_successfully_1min";

    public static final String SYSTEM_EXCEPTIONS_TOTAL_1min = "system_exceptions_1min";

    public static final String USER_EXCEPTIONS_TOTAL_1min = "user_exceptions_1min";

    public static final String SOURCE_EXCEPTIONS_TOTAL_1min = "source_exceptions_1min";

    public static final String SINK_EXCEPTIONS_TOTAL_1min = "sink_exceptions_1min";

    public static final String PROCESS_LATENCY_MS_1min = "process_latency_ms_1min";

    public static final String RECEIVED_TOTAL_1min = "received_1min";

    /**
     * Declare Prometheus stats. *
     */
    final Counter statTotalProcessedSuccessfully;

    final Counter statTotalSysExceptions;

    final Counter statTotalUserExceptions;

    final Summary statProcessLatency;

    final Gauge statlastInvocation;

    final Counter statTotalRecordsReceived;

    // windowed metrics
    final Counter statTotalProcessedSuccessfully1min;

    final Counter statTotalSysExceptions1min;

    final Counter statTotalUserExceptions1min;

    final Summary statProcessLatency1min;

    final Counter statTotalRecordsReceived1min;

    // exceptions
    final Gauge userExceptions;

    final Gauge sysExceptions;

    final Gauge sourceExceptions;

    final Gauge sinkExceptions;

    // As an optimization
    private final Counter.Child statTotalProcessedSuccessfullyChild;

    private final Counter.Child statTotalSysExceptionsChild;

    private final Counter.Child statTotalUserExceptionsChild;

    private final Summary.Child statProcessLatencyChild;

    private final Gauge.Child statlastInvocationChild;

    private final Counter.Child statTotalRecordsReceivedChild;

    private Counter.Child statTotalProcessedSuccessfully1minChild;

    private Counter.Child statTotalSysExceptions1minChild;

    private Counter.Child statTotalUserExceptions1minChild;

    private Summary.Child statProcessLatency1minChild;

    private Counter.Child statTotalRecordsReceivedChild1min;

    @Getter
    private EvictingQueue<InstanceCommunication.FunctionStatus.ExceptionInformation> latestUserExceptions = EvictingQueue.create(10);

    @Getter
    private EvictingQueue<InstanceCommunication.FunctionStatus.ExceptionInformation> latestSystemExceptions = EvictingQueue.create(10);

    private final RateLimiter userExceptionRateLimiter;

    private final RateLimiter sysExceptionRateLimiter;

    public FunctionStatsManager(FunctionCollectorRegistry collectorRegistry, String[] metricsLabels, ScheduledExecutorService scheduledExecutorService) {
        super(collectorRegistry, metricsLabels, scheduledExecutorService);
        statTotalProcessedSuccessfully = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + PROCESSED_SUCCESSFULLY_TOTAL, Counter.build().name(PULSAR_FUNCTION_METRICS_PREFIX + PROCESSED_SUCCESSFULLY_TOTAL).help("Total number of messages processed successfully.").labelNames(METRICS_LABEL_NAMES).create());
        statTotalProcessedSuccessfullyChild = statTotalProcessedSuccessfully.labels(metricsLabels);
        statTotalSysExceptions = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + SYSTEM_EXCEPTIONS_TOTAL, Counter.build().name(PULSAR_FUNCTION_METRICS_PREFIX + SYSTEM_EXCEPTIONS_TOTAL).help("Total number of system exceptions.").labelNames(METRICS_LABEL_NAMES).create());
        statTotalSysExceptionsChild = statTotalSysExceptions.labels(metricsLabels);
        statTotalUserExceptions = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + USER_EXCEPTIONS_TOTAL, Counter.build().name(PULSAR_FUNCTION_METRICS_PREFIX + USER_EXCEPTIONS_TOTAL).help("Total number of user exceptions.").labelNames(METRICS_LABEL_NAMES).create());
        statTotalUserExceptionsChild = statTotalUserExceptions.labels(metricsLabels);
        statProcessLatency = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + PROCESS_LATENCY_MS, Summary.build().name(PULSAR_FUNCTION_METRICS_PREFIX + PROCESS_LATENCY_MS).help("Process latency in milliseconds.").quantile(0.5, 0.01).quantile(0.9, 0.01).quantile(0.99, 0.01).quantile(0.999, 0.01).labelNames(METRICS_LABEL_NAMES).create());
        statProcessLatencyChild = statProcessLatency.labels(metricsLabels);
        statlastInvocation = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + LAST_INVOCATION, Gauge.build().name(PULSAR_FUNCTION_METRICS_PREFIX + LAST_INVOCATION).help("The timestamp of the last invocation of the function.").labelNames(METRICS_LABEL_NAMES).create());
        statlastInvocationChild = statlastInvocation.labels(metricsLabels);
        statTotalRecordsReceived = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + RECEIVED_TOTAL, Counter.build().name(PULSAR_FUNCTION_METRICS_PREFIX + RECEIVED_TOTAL).help("Total number of messages received from source.").labelNames(METRICS_LABEL_NAMES).create());
        statTotalRecordsReceivedChild = statTotalRecordsReceived.labels(metricsLabels);
        statTotalProcessedSuccessfully1min = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + PROCESSED_SUCCESSFULLY_TOTAL_1min, Counter.build().name(PULSAR_FUNCTION_METRICS_PREFIX + PROCESSED_SUCCESSFULLY_TOTAL_1min).help("Total number of messages processed successfully in the last 1 minute.").labelNames(METRICS_LABEL_NAMES).create());
        statTotalProcessedSuccessfully1minChild = statTotalProcessedSuccessfully1min.labels(metricsLabels);
        statTotalSysExceptions1min = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + SYSTEM_EXCEPTIONS_TOTAL_1min, Counter.build().name(PULSAR_FUNCTION_METRICS_PREFIX + SYSTEM_EXCEPTIONS_TOTAL_1min).help("Total number of system exceptions in the last 1 minute.").labelNames(METRICS_LABEL_NAMES).create());
        statTotalSysExceptions1minChild = statTotalSysExceptions1min.labels(metricsLabels);
        statTotalUserExceptions1min = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + USER_EXCEPTIONS_TOTAL_1min, Counter.build().name(PULSAR_FUNCTION_METRICS_PREFIX + USER_EXCEPTIONS_TOTAL_1min).help("Total number of user exceptions in the last 1 minute.").labelNames(METRICS_LABEL_NAMES).create());
        statTotalUserExceptions1minChild = statTotalUserExceptions1min.labels(metricsLabels);
        statProcessLatency1min = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + PROCESS_LATENCY_MS_1min, Summary.build().name(PULSAR_FUNCTION_METRICS_PREFIX + PROCESS_LATENCY_MS_1min).help("Process latency in milliseconds in the last 1 minute.").quantile(0.5, 0.01).quantile(0.9, 0.01).quantile(0.99, 0.01).quantile(0.999, 0.01).labelNames(METRICS_LABEL_NAMES).create());
        statProcessLatency1minChild = statProcessLatency1min.labels(metricsLabels);
        statTotalRecordsReceived1min = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + RECEIVED_TOTAL_1min, Counter.build().name(PULSAR_FUNCTION_METRICS_PREFIX + RECEIVED_TOTAL_1min).help("Total number of messages received from source in the last 1 minute.").labelNames(METRICS_LABEL_NAMES).create());
        statTotalRecordsReceivedChild1min = statTotalRecordsReceived1min.labels(metricsLabels);
        userExceptions = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + "user_exception", Gauge.build().name(PULSAR_FUNCTION_METRICS_PREFIX + "user_exception").labelNames(EXCEPTION_METRICS_LABEL_NAMES).help("Exception from user code.").create());
        sysExceptions = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + "system_exception", Gauge.build().name(PULSAR_FUNCTION_METRICS_PREFIX + "system_exception").labelNames(EXCEPTION_METRICS_LABEL_NAMES).help("Exception from system code.").create());
        sourceExceptions = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + "source_exception", Gauge.build().name(PULSAR_FUNCTION_METRICS_PREFIX + "source_exception").labelNames(EXCEPTION_METRICS_LABEL_NAMES).help("Exception from source.").create());
        sinkExceptions = collectorRegistry.registerIfNotExist(PULSAR_FUNCTION_METRICS_PREFIX + "sink_exception", Gauge.build().name(PULSAR_FUNCTION_METRICS_PREFIX + "sink_exception").labelNames(EXCEPTION_METRICS_LABEL_NAMES).help("Exception from sink.").create());
        userExceptionRateLimiter = RateLimiter.create(5.0d / 60.0d);
        sysExceptionRateLimiter = RateLimiter.create(5.0d / 60.0d);
    }

    public void addUserException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addSystemException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String[] getExceptionMetricsLabels(Throwable ex) {
        String[] exceptionMetricsLabels = Arrays.copyOf(metricsLabels, metricsLabels.length + 1);
        exceptionMetricsLabels[exceptionMetricsLabels.length - 1] = ex.getMessage() != null ? ex.getMessage() : "";
        return exceptionMetricsLabels;
    }

    @Override
    public void incrTotalReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrTotalProcessedSuccessfully() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrSysExceptions(Throwable sysException) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrUserExceptions(Throwable userException) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrSourceExceptions(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrSinkExceptions(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setLastInvocation(long ts) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void processTimeEnd(long startTime) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getTotalProcessedSuccessfully() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getTotalRecordsReceived() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getTotalSysExceptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getTotalUserExceptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getLastInvocation() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getAvgProcessLatency() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getProcessLatency50P() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getProcessLatency90P() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getProcessLatency99P() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getProcessLatency99_9P() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getTotalProcessedSuccessfully1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getTotalRecordsReceived1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getTotalSysExceptions1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getTotalUserExceptions1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getAvgProcessLatency1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EvictingQueue<InstanceCommunication.FunctionStatus.ExceptionInformation> getLatestSourceExceptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public EvictingQueue<InstanceCommunication.FunctionStatus.ExceptionInformation> getLatestSinkExceptions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getProcessLatency50P1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getProcessLatency90P1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getProcessLatency99P1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getProcessLatency99_9P1min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
