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
package org.apache.pulsar.broker.cache;

import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.LoadBalanceResources;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.policies.data.ResourceQuota;

public class BundlesQuotas {

    LoadBalanceResources loadBalanceResources;

    // Default initial quota
    static final ResourceQuota INITIAL_QUOTA = new ResourceQuota();

    static {
        // incoming msg / sec
        INITIAL_QUOTA.setMsgRateIn(40);
        // outgoing msg / sec
        INITIAL_QUOTA.setMsgRateOut(120);
        // incoming bytes / sec
        INITIAL_QUOTA.setBandwidthIn(100000);
        // outgoing bytes / sec
        INITIAL_QUOTA.setBandwidthOut(300000);
        // Mbytes
        INITIAL_QUOTA.setMemory(80);
        // allow dynamically re-calculating
        INITIAL_QUOTA.setDynamic(true);
    }

    public BundlesQuotas(PulsarService pulsar) {
        loadBalanceResources = pulsar.getPulsarResources().getLoadBalanceResources();
    }

    public CompletableFuture<Void> setDefaultResourceQuota(ResourceQuota quota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ResourceQuota> getDefaultResourceQuota() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> setResourceQuota(String bundle, ResourceQuota quota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> setResourceQuota(NamespaceBundle bundle, ResourceQuota quota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ResourceQuota> getResourceQuota(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ResourceQuota> getResourceQuota(String bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> resetResourceQuota(NamespaceBundle bundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
