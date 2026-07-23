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

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.beans.Transient;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import lombok.ToString;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;

/**
 * Definition of Pulsar policies.
 */
@ToString
public class Policies {

    @SuppressWarnings("checkstyle:MemberName")
    public final AuthPolicies auth_policies = AuthPolicies.builder().build();

    @SuppressWarnings("checkstyle:MemberName")
    public Set<String> replication_clusters = new HashSet<>();

    /**
     * This field has a unique usage: defines whether a namespace is allowed to access by the current cluster.
     * Instead of access this field directly, please call {@link BrokerService#isCurrentClusterAllowed}.
     */
    @SuppressWarnings("checkstyle:MemberName")
    public Set<String> allowed_clusters = new HashSet<>();

    public BundlesData bundles;

    @SuppressWarnings("checkstyle:MemberName")
    public Map<BacklogQuota.BacklogQuotaType, BacklogQuota> backlog_quota_map = new HashMap<>();

    @Deprecated
    public Map<String, DispatchRateImpl> clusterDispatchRate = new HashMap<>();

    public Map<String, DispatchRateImpl> topicDispatchRate = new HashMap<>();

    public Map<String, DispatchRateImpl> subscriptionDispatchRate = new HashMap<>();

    public Map<String, DispatchRateImpl> replicatorDispatchRate = new HashMap<>();

    public Map<String, SubscribeRate> clusterSubscribeRate = new HashMap<>();

    public PersistencePolicies persistence = null;

    // If set, it will override the broker settings for enabling deduplication
    public Boolean deduplicationEnabled = null;

    // If set, it will override the broker settings for allowing auto topic creation
    public AutoTopicCreationOverride autoTopicCreationOverride = null;

    // If set, it will override the broker settings for allowing auto subscription creation
    public AutoSubscriptionCreationOverride autoSubscriptionCreationOverride = null;

    public Map<String, PublishRate> publishMaxMessageRate = new HashMap<>();

    @SuppressWarnings("checkstyle:MemberName")
    public Map<String, Integer> latency_stats_sample_rate = new HashMap<>();

    @SuppressWarnings("checkstyle:MemberName")
    public Integer message_ttl_in_seconds = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer subscription_expiration_time_minutes = null;

    @SuppressWarnings("checkstyle:MemberName")
    public RetentionPolicies retention_policies = null;

    public boolean deleted = false;

    public static final String FIRST_BOUNDARY = "0x00000000";

    public static final String LAST_BOUNDARY = "0xffffffff";

    @SuppressWarnings("checkstyle:MemberName")
    public boolean encryption_required = false;

    @SuppressWarnings("checkstyle:MemberName")
    public DelayedDeliveryPolicies delayed_delivery_policies = null;

    @SuppressWarnings("checkstyle:MemberName")
    public InactiveTopicPolicies inactive_topic_policies = null;

    @SuppressWarnings("checkstyle:MemberName")
    public SubscriptionAuthMode subscription_auth_mode = SubscriptionAuthMode.None;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_producers_per_topic = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_consumers_per_topic = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_consumers_per_subscription = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_unacked_messages_per_consumer = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_unacked_messages_per_subscription = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_subscriptions_per_topic = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Long compaction_threshold = null;

    @SuppressWarnings("checkstyle:MemberName")
    public long offload_threshold = -1;

    @SuppressWarnings("checkstyle:MemberName")
    public long offload_threshold_in_seconds = -1;

    @SuppressWarnings("checkstyle:MemberName")
    public Long offload_deletion_lag_ms = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_topics_per_namespace = null;

    @SuppressWarnings("checkstyle:MemberName")
    @Deprecated
    public SchemaAutoUpdateCompatibilityStrategy schema_auto_update_compatibility_strategy = null;

    @SuppressWarnings("checkstyle:MemberName")
    public SchemaCompatibilityStrategy schema_compatibility_strategy = SchemaCompatibilityStrategy.UNDEFINED;

    @SuppressWarnings("checkstyle:MemberName")
    public Boolean is_allow_auto_update_schema = null;

    @SuppressWarnings("checkstyle:MemberName")
    public boolean schema_validation_enforced = false;

    @SuppressWarnings("checkstyle:MemberName")
    public OffloadPolicies offload_policies = null;

    public Integer deduplicationSnapshotIntervalSeconds = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Set<String> subscription_types_enabled = new HashSet<>();

    @SuppressWarnings("checkstyle:MemberName")
    public Set<String> // Default to null to fallback to broker level configuration
    allowed_topic_property_keys_for_metrics = null;

    public Map<String, String> properties = new HashMap<>();

    @SuppressWarnings("checkstyle:MemberName")
    public String resource_group_name = null;

    public boolean migrated;

    public Boolean dispatcherPauseOnAckStatePersistentEnabled;

    public enum BundleType {

        LARGEST, HOT
    }

    @SuppressWarnings("checkstyle:MemberName")
    public EntryFilters entryFilters = null;

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object obj) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @JsonIgnore
    @Transient
    public String getClusterThatCanDeleteNamespace() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean checkNewReplicationClusters(Policies oldNsPolicies, Set<String> newReplicationClusters) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean checkNewAllowedClusters(Policies oldNsPolicies, Set<String> newAllowedClusters) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean checkAllowedAndReplicationClusters() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
