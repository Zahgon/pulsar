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

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.util.concurrent.UncheckedExecutionException;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Parser of a value from the namespace field provided in configuration.
 */
public class NamespaceName implements ServiceUnitId {

    private final String namespace;

    private final String tenant;

    private final String localName;

    private static final LoadingCache<String, NamespaceName> cache = CacheBuilder.newBuilder().maximumSize(100000).expireAfterAccess(30, TimeUnit.MINUTES).build(new CacheLoader<String, NamespaceName>() {

        @Override
        public NamespaceName load(String name) throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    });

    public static final NamespaceName SYSTEM_NAMESPACE = NamespaceName.get("pulsar/system");

    public static NamespaceName get(String tenant, String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NamespaceName get(String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Optional<NamespaceName> getIfValid(String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressFBWarnings("DCN_NULLPOINTER_EXCEPTION")
    private NamespaceName(String namespace) {
        // Verify it's a proper namespace
        // The namespace name is composed of <tenant>/<namespace>
        try {
            String[] parts = namespace.split("/");
            if (parts.length == 2) {
                validateNamespaceName(parts[0], parts[1]);
                tenant = parts[0];
                localName = parts[1];
            } else if (parts.length == 3) {
                throw new IllegalArgumentException("V1 namespace names (with cluster component) are no longer supported. " + "Please use the V2 format: '<tenant>/<namespace>'. Got: " + namespace);
            } else {
                throw new IllegalArgumentException("Invalid namespace format. namespace: " + namespace);
            }
        } catch (IllegalArgumentException | NullPointerException e) {
            throw new IllegalArgumentException("Invalid namespace format." + " expected <tenant>/<namespace>" + " but got: " + namespace, e);
        }
        this.namespace = namespace;
    }

    public String getTenant() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getLocalName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getPersistentTopicName(String localTopic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    String getTopicName(TopicDomain domain, String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object obj) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void validateNamespaceName(String tenant, String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public NamespaceName getNamespaceObject() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean includes(TopicName topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
