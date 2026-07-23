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
package org.apache.pulsar.broker.resources;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.apache.pulsar.common.policies.data.ResourceGroup;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;

public class ResourceGroupResources extends BaseResources<ResourceGroup> {

    private static final String BASE_PATH = "/admin/resourcegroups";

    public ResourceGroupResources(MetadataStore store, int operationTimeoutSec) {
        super(store, ResourceGroup.class, operationTimeoutSec);
    }

    public Optional<ResourceGroup> getResourceGroup(String resourceGroupName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<Optional<ResourceGroup>> getResourceGroupAsync(String resourceGroupName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean resourceGroupExists(String resourceGroupName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void createResourceGroup(String resourceGroupName, ResourceGroup rg) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void deleteResourceGroup(String resourceGroupName) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateResourceGroup(String resourceGroupName, Function<ResourceGroup, ResourceGroup> modifyFunction) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<String> listResourceGroups() throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public CompletableFuture<List<String>> listResourceGroupsAsync() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isResourceGroupPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Optional<String> resourceGroupNameFromPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
