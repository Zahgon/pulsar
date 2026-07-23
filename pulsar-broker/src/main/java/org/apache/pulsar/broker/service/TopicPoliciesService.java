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
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;
import org.apache.pulsar.common.events.PulsarEvent;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.util.FutureUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Topic policies service.
 */
@InterfaceStability.Stable
@InterfaceAudience.LimitedPrivate
public interface TopicPoliciesService extends AutoCloseable {

    String GLOBAL_POLICIES_MSG_KEY_PREFIX = "__G__";

    Logger LOG = LoggerFactory.getLogger(TopicPoliciesService.class);

    TopicPoliciesService DISABLED = new TopicPoliciesServiceDisabled();

    /**
     * Delete policies for a topic asynchronously.
     *
     * @param topicName topic name
     */
    CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName);

    default CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName, boolean keepGlobalPoliciesAfterDeleting) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Update policies for a topic asynchronously.
     * The policyUpdater will be called with a TopicPolicies object (either newly created or cloned from existing)
     * which can be safely mutated. The service will handle writing this updated object.
     *
     * @param topicName       topic name
     * @param isGlobalPolicy  true if the global policy is to be updated, false for local
     * @param skipUpdateWhenTopicPolicyDoesntExist when true, skips the update if the topic policy does not already
     *                                             exist. This is useful for cases when the policyUpdater is removing
     *                                             a setting in the policy.
     * @param policyUpdater   a function that modifies the TopicPolicies
     * @return a CompletableFuture that completes when the update has been completed with read-your-writes consistency.
     */
    CompletableFuture<Void> updateTopicPoliciesAsync(TopicName topicName, boolean isGlobalPolicy, boolean skipUpdateWhenTopicPolicyDoesntExist, Consumer<TopicPolicies> policyUpdater);

    /**
     * It controls the behavior of {@link TopicPoliciesService#getTopicPoliciesAsync}.
     */
    enum GetType {

        // only get the global policies
        GLOBAL_ONLY,
        // only get the local policies
        LOCAL_ONLY
    }

    /**
     * Retrieve the topic policies.
     */
    CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsync(TopicName topicName, GetType type);

    default void start(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * @implNote This method is never called unless by the default implementation of
     * {@link TopicPoliciesService#registerListenerAsync(TopicName, TopicPolicyListener)}, which is actually called
     * internally. This method is only retained for backward compatibility on custom implementations.
     */
    @Deprecated
    boolean registerListener(TopicName topicName, TopicPolicyListener listener);

    default CompletableFuture<Boolean> registerListenerAsync(TopicName topicName, TopicPolicyListener listener) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Unregister the topic policies listener.
     */
    void unregisterListener(TopicName topicName, TopicPolicyListener listener);

    class TopicPoliciesServiceDisabled implements TopicPoliciesService {

        @Override
        public CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<Void> updateTopicPoliciesAsync(TopicName topicName, boolean isGlobalPolicy, boolean skipUpdateWhenTopicPolicyDoesntExist, Consumer<TopicPolicies> policyUpdater) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsync(TopicName topicName, GetType type) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean registerListener(TopicName topicName, TopicPolicyListener listener) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void unregisterListener(TopicName topicName, TopicPolicyListener listener) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static String getEventKey(PulsarEvent event, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static String wrapEventKey(String originalKey, boolean isGlobalPolicies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static boolean isGlobalPolicy(Message<PulsarEvent> msg) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static TopicName unwrapEventKey(String originalKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
