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

import com.google.common.annotations.VisibleForTesting;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.jspecify.annotations.Nullable;

/**
 * Topic policies service backed by Pulsar metadata stores.
 */
@Slf4j
public class MetadataStoreTopicPoliciesService implements TopicPoliciesService {

    public static final String GLOBAL_POLICIES_ROOT = "/admin/topic-policies/global";

    public static final String LOCAL_POLICIES_ROOT = "/admin/topic-policies/local";

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final Map<TopicName, List<TopicPolicyListener>> listeners = new ConcurrentHashMap<>();

    private MetadataCache<TopicPolicies> localPoliciesCache;

    private MetadataCache<TopicPolicies> globalPoliciesCache;

    @Override
    public void start(PulsarService pulsar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName, boolean keepGlobalPoliciesAfterDeleting) {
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

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private MetadataCache<TopicPolicies> cache(boolean isGlobalPolicy) {
        return isGlobalPolicy ? globalPoliciesCache : localPoliciesCache;
    }

    private CompletableFuture<Void> deleteIfExists(MetadataCache<TopicPolicies> cache, String path) {
        return cache.delete(path).handle((__, error) -> {
            cache.invalidate(path);
            if (error == null || FutureUtil.unwrapCompletionException(error) instanceof NotFoundException) {
                return null;
            }
            throw FutureUtil.wrapToCompletionException(error);
        });
    }

    private static TopicPolicies updatePolicies(Optional<TopicPolicies> currentPolicies, boolean isGlobalPolicy, Consumer<TopicPolicies> policyUpdater) {
        TopicPolicies policies = currentPolicies.map(TopicPolicies::clone).orElseGet(TopicPolicies::new);
        policies.setIsGlobal(isGlobalPolicy);
        policyUpdater.accept(policies);
        return policies;
    }

    private void handleNotification(Notification notification, boolean isGlobalPolicy) {
        if (closed.get() || (notification.getType() != NotificationType.Created && notification.getType() != NotificationType.Modified && notification.getType() != NotificationType.Deleted)) {
            return;
        }
        String path = notification.getPath();
        String root = isGlobalPolicy ? GLOBAL_POLICIES_ROOT : LOCAL_POLICIES_ROOT;
        Optional<TopicName> topicName = topicNameFromPath(root, path);
        if (topicName.isEmpty()) {
            return;
        }
        MetadataCache<TopicPolicies> cache = cache(isGlobalPolicy);
        cache.invalidate(path);
        if (notification.getType() == NotificationType.Deleted) {
            notifyListeners(topicName.get(), null);
            return;
        }
        cache.get(path).whenComplete((policies, error) -> {
            if (error != null) {
                log.warn("[{}] Failed to refresh topic policies after metadata notification", path, error);
                return;
            }
            notifyListeners(topicName.get(), policies.map(policy -> cloneWithScope(policy, isGlobalPolicy)).orElse(null));
        });
    }

    private void notifyListeners(TopicName topicName, @Nullable TopicPolicies policies) {
        List<TopicPolicyListener> topicListeners = listeners.get(topicName);
        if (topicListeners == null) {
            return;
        }
        for (TopicPolicyListener listener : topicListeners) {
            try {
                listener.onUpdate(policies == null ? null : policies.clone());
            } catch (Throwable error) {
                log.error("[{}] Call topic policy listener error", topicName, error);
            }
        }
    }

    private static TopicName normalizeTopicName(TopicName topicName) {
        return TopicName.get(topicName.getPartitionedTopicName());
    }

    private static TopicPolicies cloneWithScope(TopicPolicies policies, boolean isGlobalPolicy) {
        TopicPolicies cloned = policies.clone();
        cloned.setIsGlobal(isGlobalPolicy);
        return cloned;
    }

    @VisibleForTesting
    public CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesDirectFromStore(TopicName topicName, boolean isGlobal) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    static String pathFor(TopicName topicName, boolean isGlobalPolicy) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    private static Optional<TopicName> topicNameFromPath(String root, String path) {
        if (!path.startsWith(root + "/")) {
            return Optional.empty();
        }
        String[] parts = path.substring(root.length() + 1).split("/", 4);
        if (parts.length != 4) {
            return Optional.empty();
        }
        return Optional.of(TopicName.get(parts[2], parts[0], parts[1], Codec.decode(parts[3])));
    }
}
