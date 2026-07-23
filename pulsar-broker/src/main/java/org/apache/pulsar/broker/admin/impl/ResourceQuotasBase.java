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
package org.apache.pulsar.broker.admin.impl;

import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.policies.data.ResourceQuota;

@Slf4j
public abstract class ResourceQuotasBase extends NamespacesBase {

    public ResourceQuota getDefaultResourceQuota() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<ResourceQuota> getDefaultResourceQuotaAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Void> setDefaultResourceQuotaAsync(ResourceQuota quota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<ResourceQuota> internalGetNamespaceBundleResourceQuota(String bundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalSetNamespaceBundleResourceQuota(String bundleRange, ResourceQuota quota) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalRemoveNamespaceBundleResourceQuota(String bundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<NamespaceBundle> getNamespaceBundleRangeAsync(String bundleRange, boolean checkReadOnly) {
        CompletableFuture<Void> ret = validateSuperUserAccessAsync().thenCompose(__ -> {
            if (checkReadOnly) {
                return validatePoliciesReadOnlyAccessAsync();
            } else {
                return CompletableFuture.completedFuture(null);
            }
        });
        return ret.thenCompose(__ -> validateNamespaceBundleRangeAsync(namespaceName, bundleRange));
    }
}
