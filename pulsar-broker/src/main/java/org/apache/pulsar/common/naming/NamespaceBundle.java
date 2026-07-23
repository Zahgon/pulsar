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
package org.apache.pulsar.common.naming;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import java.util.Objects;

public class NamespaceBundle implements ServiceUnitId, Comparable<NamespaceBundle> {

    private final NamespaceName nsname;

    private final Range<Long> keyRange;

    private final NamespaceBundleFactory factory;

    // Issue#596: remove this once we remove broker persistent/non-persistent mode configuration
    // it is used by load-manager while considering bundle ownership
    private boolean hasNonPersistentTopic = false;

    private final String key;

    private final String bundleRange;

    public NamespaceBundle(NamespaceName nsname, Range<Long> keyRange, NamespaceBundleFactory factory) {
        this.nsname = Objects.requireNonNull(nsname);
        this.keyRange = Objects.requireNonNull(keyRange);
        checkArgument(this.keyRange.lowerBoundType().equals(BoundType.CLOSED), "Invalid hash range. Lower Endpoint has to be inclusive");
        checkArgument((this.keyRange.upperEndpoint().equals(NamespaceBundles.FULL_UPPER_BOUND) && this.keyRange.upperBoundType().equals(BoundType.CLOSED)) || (!this.keyRange.upperEndpoint().equals(NamespaceBundles.FULL_UPPER_BOUND) && this.keyRange.upperBoundType().equals(BoundType.OPEN)), "Invalid hash range. Upper Endpoint should be exclusive unless it is 0xffffffff");
        checkArgument(!this.keyRange.isEmpty(), "Cannot create bundle object for an empty key range");
        this.factory = Objects.requireNonNull(factory);
        this.key = getKey(this.nsname, this.keyRange);
        this.bundleRange = String.format("0x%08x_0x%08x", keyRange.lowerEndpoint(), keyRange.upperEndpoint());
    }

    @Override
    public NamespaceName getNamespaceObject() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int compareTo(NamespaceBundle other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean includes(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getBundleRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String getKey(NamespaceName nsname, Range<Long> keyRange) {
        return String.format("%s/0x%08x_0x%08x", nsname, keyRange.lowerEndpoint(), keyRange.upperEndpoint());
    }

    public Range<Long> getKeyRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Long getLowerEndpoint() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Long getUpperEndpoint() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean hasNonPersistentTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setHasNonPersistentTopic(boolean hasNonPersistentTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getBundleRange(String namespaceBundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getBundleNamespace(String namespaceBundle) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public NamespaceBundleFactory getNamespaceBundleFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
