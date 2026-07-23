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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/**
 * The cache for the bundle ranges.
 * The first key is the broker id and the second key is the namespace name, the value is the set of bundle ranges of
 * that namespace. When the broker key is accessed if the associated value is not present, an empty map will be created
 * as the initial value that will never be removed.
 * Therefore, for each broker, there could only be one internal map during the whole lifetime. Then it will be safe
 * to apply the synchronized key word on the value for thread safe operations.
 */
public class BundleRangeCache {

    // Map from brokers to namespaces to the bundle ranges in that namespace assigned to that broker.
    // Used to distribute bundles within a namespace evenly across brokers.
    private final Map<String, Map<String, Set<String>>> data = new ConcurrentHashMap<>();

    public void reloadFromBundles(String broker, Stream<String> bundles) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void add(String broker, String namespace, String bundleRange) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getBundleRangeCount(String broker, String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, List<String>> getBrokerToNamespacesMap() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
