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
package org.apache.pulsar.broker.loadbalance.impl;

import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.broker.loadbalance.ResourceDescription;
import org.apache.pulsar.policies.data.loadbalancer.ResourceUsage;

public class PulsarResourceDescription extends ResourceDescription {

    // entry example : "cpu"->ResourceUsage(usage=80, limit=100)
    private Map<String, ResourceUsage> resourceUsageByName;

    public PulsarResourceDescription() {
        resourceUsageByName = new HashMap<String, ResourceUsage>();
    }

    @Override
    public int compareTo(ResourceDescription o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean exactlyEquals(Map<String, ResourceUsage> o) {
        if (this.resourceUsageByName.size() != o.size()) {
            return false;
        }
        return this.resourceUsageByName.entrySet().stream().allMatch(e -> e.getValue().equals(o.get(e.getKey())));
    }

    @Override
    public void removeUsage(ResourceDescription rd) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void addUsage(ResourceDescription rd) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getUsagePct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, ResourceUsage> getResourceUsage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void put(String resourceType, ResourceUsage resourceUsage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long calculateRank() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
