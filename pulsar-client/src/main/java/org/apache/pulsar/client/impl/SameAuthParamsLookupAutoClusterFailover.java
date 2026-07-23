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

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.Arrays;
import java.util.HashSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.ServiceUrlProvider;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * A service URL provider that probes multiple Pulsar service URLs with the same authentication
 * parameters and fails over according to service health.
 *
 * <p>Each instance is tied to the lifecycle of one {@link PulsarClient}. Once initialized by a
 * Pulsar client, it must not be reused by another client. Create a new provider instance for each
 * Pulsar client.
 */
@Slf4j
@SuppressFBWarnings(value = { "EI_EXPOSE_REP2" })
public class SameAuthParamsLookupAutoClusterFailover implements ServiceUrlProvider {

    private PulsarClientImpl pulsarClient;

    private ScheduledExecutorService executor;

    private volatile boolean closed;

    private ScheduledFuture<?> scheduledCheckTask;

    @Getter
    private int failoverThreshold = 5;

    @Getter
    private int recoverThreshold = 5;

    @Getter
    private long checkHealthyIntervalMs = 1000;

    @Getter
    private boolean markTopicNotFoundAsAvailable = true;

    @Getter
    private String testTopic = "public/default/tp_test";

    private String[] pulsarServiceUrlArray;

    private PulsarServiceState[] pulsarServiceStateArray;

    private MutableInt[] checkCounterArray;

    @Getter
    private volatile int currentPulsarServiceIndex;

    private SameAuthParamsLookupAutoClusterFailover() {
    }

    @Override
    public synchronized void initialize(PulsarClient client) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private int firstHealthyPulsarService() {
        for (int i = 0; i <= currentPulsarServiceIndex; i++) {
            if (pulsarServiceStateArray[i] == PulsarServiceState.Healthy || pulsarServiceStateArray[i] == PulsarServiceState.PreFail) {
                return i;
            }
        }
        return -1;
    }

    private int findFailoverTo() {
        for (int i = currentPulsarServiceIndex + 1; i < pulsarServiceUrlArray.length; i++) {
            if (probeAvailable(i)) {
                return i;
            } else {
                // Mark the service as Failed to prevent a spurious recovery to it
                // after we failover to a higher-indexed service.
                pulsarServiceStateArray[i] = PulsarServiceState.Failed;
                checkCounterArray[i].setValue(0);
            }
        }
        return -1;
    }

    private void checkPulsarServices() {
        for (int i = 0; i <= currentPulsarServiceIndex; i++) {
            if (probeAvailable(i)) {
                switch(pulsarServiceStateArray[i]) {
                    case Healthy:
                        {
                            break;
                        }
                    case PreFail:
                        {
                            pulsarServiceStateArray[i] = PulsarServiceState.Healthy;
                            checkCounterArray[i].setValue(0);
                            break;
                        }
                    case Failed:
                        {
                            pulsarServiceStateArray[i] = PulsarServiceState.PreRecover;
                            checkCounterArray[i].setValue(1);
                            break;
                        }
                    case PreRecover:
                        {
                            checkCounterArray[i].setValue(checkCounterArray[i].getValue() + 1);
                            if (checkCounterArray[i].getValue() >= recoverThreshold) {
                                pulsarServiceStateArray[i] = PulsarServiceState.Healthy;
                                checkCounterArray[i].setValue(0);
                            }
                            break;
                        }
                }
            } else {
                switch(pulsarServiceStateArray[i]) {
                    case Healthy:
                        {
                            pulsarServiceStateArray[i] = PulsarServiceState.PreFail;
                            checkCounterArray[i].setValue(1);
                            break;
                        }
                    case PreFail:
                        {
                            checkCounterArray[i].setValue(checkCounterArray[i].getValue() + 1);
                            if (checkCounterArray[i].getValue() >= failoverThreshold) {
                                pulsarServiceStateArray[i] = PulsarServiceState.Failed;
                                checkCounterArray[i].setValue(0);
                            }
                            break;
                        }
                    case Failed:
                        {
                            break;
                        }
                    case PreRecover:
                        {
                            pulsarServiceStateArray[i] = PulsarServiceState.Failed;
                            checkCounterArray[i].setValue(0);
                            break;
                        }
                }
            }
        }
    }

    private boolean probeAvailable(int brokerServiceIndex) {
        String url = pulsarServiceUrlArray[brokerServiceIndex];
        try {
            LookupTopicResult res = pulsarClient.getLookup(url).getBroker(TopicName.get(testTopic)).get(3, TimeUnit.SECONDS);
            if (log.isDebugEnabled()) {
                log.debug("Success to probe available(lookup res: {}), [{}] {}}. States: {}, Counters: {}", res.toString(), brokerServiceIndex, url, Arrays.toString(pulsarServiceStateArray), Arrays.toString(checkCounterArray));
            }
            return true;
        } catch (Exception e) {
            Throwable actEx = FutureUtil.unwrapCompletionException(e);
            if (actEx instanceof PulsarAdminException.NotFoundException || actEx instanceof PulsarClientException.NotFoundException || actEx instanceof PulsarClientException.TopicDoesNotExistException || actEx instanceof PulsarClientException.LookupException) {
                if (markTopicNotFoundAsAvailable) {
                    if (log.isDebugEnabled()) {
                        log.debug("Success to probe available(case tenant/namespace/topic not found), [{}] {}." + " States: {}, Counters: {}", brokerServiceIndex, url, Arrays.toString(pulsarServiceStateArray), Arrays.toString(checkCounterArray));
                    }
                    return true;
                } else {
                    log.warn("Failed to probe available(error tenant/namespace/topic not found), [{}] {}. States: {}," + " Counters: {}", brokerServiceIndex, url, Arrays.toString(pulsarServiceStateArray), Arrays.toString(checkCounterArray));
                    return false;
                }
            }
            log.warn("Failed to probe available, [{}] {}. States: {}, Counters: {}", brokerServiceIndex, url, Arrays.toString(pulsarServiceStateArray), Arrays.toString(checkCounterArray));
            return false;
        }
    }

    private void updateServiceUrl(int targetIndex) {
        String currentUrl = pulsarServiceUrlArray[currentPulsarServiceIndex];
        String targetUrl = pulsarServiceUrlArray[targetIndex];
        String logMsg;
        if (targetIndex < currentPulsarServiceIndex) {
            logMsg = String.format("Recover to high priority pulsar service [%s] %s --> [%s] %s. States: %s," + " Counters: %s", currentPulsarServiceIndex, currentUrl, targetIndex, targetUrl, Arrays.toString(pulsarServiceStateArray), Arrays.toString(checkCounterArray));
        } else {
            logMsg = String.format("Failover to low priority pulsar service [%s] %s --> [%s] %s. States: %s," + " Counters: %s", currentPulsarServiceIndex, currentUrl, targetIndex, targetUrl, Arrays.toString(pulsarServiceStateArray), Arrays.toString(checkCounterArray));
        }
        log.info(logMsg);
        try {
            pulsarClient.updateServiceUrl(targetUrl);
            pulsarClient.reloadLookUp();
            // When recovering to a higher-priority service, the check loop will only probe
            // indices 0..targetIndex going forward. Any transient state (e.g., PreFail from
            // a single timed-out probe) at higher indices would become stuck because those
            // indices are no longer probed. Reset them so they start fresh if a future
            // failover needs to consider them again.
            if (targetIndex < currentPulsarServiceIndex) {
                for (int i = targetIndex + 1; i < pulsarServiceStateArray.length; i++) {
                    pulsarServiceStateArray[i] = PulsarServiceState.Healthy;
                    checkCounterArray[i].setValue(0);
                }
            }
            currentPulsarServiceIndex = targetIndex;
        } catch (Exception e) {
            log.error("Failed to {}", logMsg, e);
        }
    }

    public enum PulsarServiceState {

        Healthy, PreFail, Failed, PreRecover
    }

    public static Builder builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class Builder {

        private SameAuthParamsLookupAutoClusterFailover sameAuthParamsLookupAutoClusterFailover = new SameAuthParamsLookupAutoClusterFailover();

        public Builder failoverThreshold(int failoverThreshold) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder recoverThreshold(int recoverThreshold) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder checkHealthyIntervalMs(int checkHealthyIntervalMs) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder testTopic(String testTopic) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder markTopicNotFoundAsAvailable(boolean markTopicNotFoundAsAvailable) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Builder pulsarServiceUrlArray(String[] pulsarServiceUrlArray) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public SameAuthParamsLookupAutoClusterFailover build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
