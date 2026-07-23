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

import java.util.Optional;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.common.policies.data.TopicPolicies;

/**
 * This TopicPolicyListener is used as a wrapper for the real TopicPolicyListener.
 * This prevents a race condition in initialization where the topic policy state can change while the topic policy
 * state is being applied to the topic in AbstractTopic#initTopicPolicy(). The impact of the race condition is that the
 * topic policy state would be left inconsistent until another update arrives. This is a rare corner case, but possible.
 *
 * <p>Updates received while initializing are buffered (only the latest per scope is kept) and applied by
 * {@link #completeInitialization}; updates received afterwards are forwarded immediately. The wrapper is reusable so
 * that AbstractTopic#initTopicPolicy() can be run again -- for example to retry it, which this enables but does not
 * implement. {@link #startInitialization()} begins a new buffering phase and initialization completes at most once per
 * phase. Concurrent initialization phases are not supported; {@code initTopicPolicy} runs are serialized by the caller.
 */
@Slf4j
public class TopicPolicyListenerWrapper implements TopicPolicyListener {

    private final TopicPolicyListener realTopicListener;

    // The latest value received during initialization, per scope. A null reference means no update was
    // received during initialization (the loaded value should be used); an Optional that is present holds the
    // received policies, and an empty Optional records that a delete (onUpdate(null)) was received, so the
    // loaded value must not be applied. Optional is used because the map-like field cannot itself hold null
    // while still distinguishing "not received" (null) from "received a delete" (Optional.empty()).
    private Optional<TopicPolicies> latestGlobalPolicies;

    private Optional<TopicPolicies> latestLocalPolicies;

    private boolean initialized;

    // Timestamp when the current initialization phase started, set by startInitialization(). Used only to warn if the
    // phase takes too long (i.e. completeInitialization was never called after policy loading started).
    private long initializationStartedNanos;

    private static final long INITIALIZATION_WARNING_LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30);

    private int lastIntervalLogged;

    public TopicPolicyListenerWrapper(TopicPolicyListener realTopicListener) {
        this.realTopicListener = realTopicListener;
        startInitialization();
    }

    public synchronized void startInitialization() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void onUpdate(TopicPolicies data) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void completeInitialization(TopicPolicies loadedGlobalPolicies, TopicPolicies loadedLocalPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void completeInitializationUnlessAlreadyCompleted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void emitInitialPolicies(Optional<TopicPolicies> latestReceived, TopicPolicies loaded) {
        if (latestReceived != null) {
            // A value (or a delete) was received during initialization; it supersedes the loaded value.
            realTopicListener.onUpdate(latestReceived.orElse(null));
        } else if (loaded != null) {
            realTopicListener.onUpdate(loaded);
        }
    }

    // warn if the initialization takes too long and updates have been received
    // this helps detect issues where completeInitialization didn't get called after loading policies
    private void maybeLogWarning() {
        long durationNanos = System.nanoTime() - initializationStartedNanos;
        int warningLogIntervalCount = (int) (durationNanos / INITIALIZATION_WARNING_LOG_INTERVAL_NANOS);
        if (warningLogIntervalCount > lastIntervalLogged) {
            log.warn("TopicPolicyUpdate buffered. TopicPolicyListenerWrapper initialization phase took too long. " + "completeInitialization should have been called to complete the phase. " + "topicPolicyListener={} sinceInitializationStartedMs={}", realTopicListener, TimeUnit.NANOSECONDS.toMillis(durationNanos));
            lastIntervalLogged = warningLogIntervalCount;
        }
    }
}
