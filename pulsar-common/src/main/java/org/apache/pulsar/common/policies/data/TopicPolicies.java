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
package org.apache.pulsar.common.policies.data;

import com.google.common.collect.Sets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.SneakyThrows;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.policies.data.impl.AutoSubscriptionCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.impl.BacklogQuotaImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;

/**
 * Topic policies.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TopicPolicies implements Cloneable {

    @Builder.Default
    private Map<String, BacklogQuotaImpl> backLogQuotaMap = new HashMap<>();

    @Builder.Default
    private List<SubType> subscriptionTypesEnabled = new ArrayList<>();

    private List<String> replicationClusters;

    private List<String> shadowTopics;

    private Boolean isGlobal = false;

    private PersistencePolicies persistence;

    private RetentionPolicies retentionPolicies;

    private Boolean deduplicationEnabled;

    private Integer messageTTLInSeconds;

    private Integer subscriptionExpirationTimeInMinutes;

    private Integer maxProducerPerTopic;

    private Integer maxConsumerPerTopic;

    private Integer maxConsumersPerSubscription;

    private Integer maxUnackedMessagesOnConsumer;

    private Integer maxUnackedMessagesOnSubscription;

    private Long delayedDeliveryTickTimeMillis;

    private Boolean delayedDeliveryEnabled;

    private Long delayedDeliveryMaxDelayInMillis;

    private Boolean dispatcherPauseOnAckStatePersistentEnabled;

    private OffloadPoliciesImpl offloadPolicies;

    private InactiveTopicPolicies inactiveTopicPolicies;

    private DispatchRateImpl dispatchRate;

    private DispatchRateImpl subscriptionDispatchRate;

    private Long compactionThreshold;

    private PublishRate publishRate;

    private SubscribeRate subscribeRate;

    private Integer deduplicationSnapshotIntervalSeconds;

    private Integer maxMessageSize;

    private Integer maxSubscriptionsPerTopic;

    private DispatchRateImpl replicatorDispatchRate;

    private SchemaCompatibilityStrategy schemaCompatibilityStrategy;

    private EntryFilters entryFilters;

    // If set, it will override the namespace settings for allowing auto subscription creation
    private AutoSubscriptionCreationOverrideImpl autoSubscriptionCreationOverride;

    /**
     * Subscription level policies for specific subscription.
     */
    @Builder.Default
    private Map<String, SubscriptionPolicies> /*subscription*/
    subscriptionPolicies = new HashMap<>();

    private Boolean schemaValidationEnforced;

    @SneakyThrows
    @Override
    public TopicPolicies clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isGlobalPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isReplicatorDispatchRateSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isMaxSubscriptionsPerTopicSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isMaxMessageSizeSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDeduplicationSnapshotIntervalSecondsSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isInactiveTopicPoliciesSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isOffloadPoliciesSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isMaxUnackedMessagesOnConsumerSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDelayedDeliveryTickTimeMillisSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDelayedDeliveryEnabledSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDelayedDeliveryMaxDelayInMillisSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isMaxUnackedMessagesOnSubscriptionSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isBacklogQuotaSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isPersistentPolicySet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isRetentionSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDeduplicationSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isMessageTTLSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isSubscriptionExpirationTimeInMinutesSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isMaxProducerPerTopicSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isMaxConsumerPerTopicSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isMaxConsumersPerSubscriptionSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDispatchRateSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isSubscriptionDispatchRateSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isCompactionThresholdSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isPublishRateSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isSubscribeRateSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isSchemaValidationEnforced() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Set<String> getReplicationClustersSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, SubscriptionPolicies> getSubscriptionPolicies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
