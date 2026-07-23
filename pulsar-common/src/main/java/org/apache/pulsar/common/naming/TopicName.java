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

import com.google.common.base.Splitter;
import com.google.re2j.Pattern;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.util.Codec;

/**
 * Encapsulate the parsing of the completeTopicName name.
 */
public class TopicName implements ServiceUnitId {

    public static final String PUBLIC_TENANT = "public";

    public static final String DEFAULT_NAMESPACE = "default";

    public static final String PARTITIONED_TOPIC_SUFFIX = "-partition-";

    private final String completeTopicName;

    private final TopicDomain domain;

    private final String tenant;

    private final String namespacePortion;

    private final String localName;

    private final NamespaceName namespaceName;

    private final int partitionIndex;

    private static final ConcurrentHashMap<String, TopicName> cache = new ConcurrentHashMap<>();

    public static void clearIfReachedMaxCapacity(int maxCapacity) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TopicName get(String domain, NamespaceName namespaceName, String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TopicName get(String domain, String tenant, String namespace, String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TopicName get(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TopicName getPartitionedTopicName(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isValid(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getPartitionPattern(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getPattern(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressFBWarnings("DCN_NULLPOINTER_EXCEPTION")
    private TopicName(String completeTopicName) {
        try {
            // The topic name can be in two different forms, one is fully qualified topic name,
            // the other one is short topic name
            int index = completeTopicName.indexOf("://");
            if (index < 0) {
                // The short topic name can be:
                // - <topic>
                // - <tenant>/<namespace>/<topic>
                List<String> parts = splitBySlash(completeTopicName, 0);
                this.domain = TopicDomain.persistent;
                if (parts.size() == 3) {
                    this.tenant = parts.get(0);
                    this.namespacePortion = parts.get(1);
                    this.localName = parts.get(2);
                } else if (parts.size() == 1) {
                    this.tenant = PUBLIC_TENANT;
                    this.namespacePortion = DEFAULT_NAMESPACE;
                    this.localName = parts.get(0);
                } else {
                    throw new IllegalArgumentException("Invalid short topic name '" + completeTopicName + "', it should be in the format of " + "<tenant>/<namespace>/<topic> or <topic>");
                }
                this.completeTopicName = domain.name() + "://" + tenant + "/" + namespacePortion + "/" + localName;
            } else {
                // Expected format: persistent://tenant/namespace/topic
                List<String> parts = splitBySlash(completeTopicName.substring(index + "://".length()), 4);
                if (parts.size() == 4) {
                    throw new IllegalArgumentException("V1 topic names (with cluster component) are no longer supported. " + "Please use the V2 format: '<domain>://tenant/namespace/topic'. Got: " + completeTopicName);
                }
                if (parts.size() == 3) {
                    this.tenant = parts.get(0);
                    this.namespacePortion = parts.get(1);
                    this.localName = parts.get(2);
                } else {
                    throw new IllegalArgumentException("Invalid topic name " + completeTopicName);
                }
                this.completeTopicName = completeTopicName;
                this.domain = TopicDomain.getEnum(completeTopicName.substring(0, index));
            }
            if (StringUtils.isBlank(localName)) {
                throw new IllegalArgumentException(String.format("Invalid topic name: %s. Topic local name must not" + " be blank.", completeTopicName));
            }
            this.partitionIndex = getPartitionIndex(localName);
            this.namespaceName = NamespaceName.get(tenant, namespacePortion);
        } catch (NullPointerException e) {
            throw new IllegalArgumentException("Invalid topic name: " + completeTopicName, e);
        }
    }

    public boolean isPersistent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getNamespace() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public NamespaceName getNamespaceObject() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TopicDomain getDomain() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getTenant() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getNamespacePortion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getLocalName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getEncodedLocalName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public TopicName getPartition(int index) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getPartitionIndex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isPartitioned() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getPartitionedTopicName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static int getPartitionIndex(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getTopicPartitionNameString(String topic, int partitionIndex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getRestPath() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getRestPath(boolean includeDomain) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getPersistenceNamingEncoding() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String fromPersistenceNamingEncoding(String mlName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getLookupName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getSchemaName() {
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

    @Override
    public boolean includes(TopicName otherTopicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String toFullTopicName(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static List<String> splitBySlash(String topic, int limit) {
        final List<String> tokens = new ArrayList<>(3);
        final int loopCount = (limit <= 0) ? Integer.MAX_VALUE : limit - 1;
        int beginIndex = 0;
        for (int i = 0; i < loopCount; i++) {
            final int endIndex = topic.indexOf('/', beginIndex);
            if (endIndex < 0) {
                tokens.add(topic.substring(beginIndex));
                return tokens;
            } else if (endIndex > beginIndex) {
                tokens.add(topic.substring(beginIndex, endIndex));
            } else {
                throw new IllegalArgumentException("Invalid topic name " + topic);
            }
            beginIndex = endIndex + 1;
        }
        if (beginIndex >= topic.length()) {
            throw new IllegalArgumentException("Invalid topic name " + topic);
        }
        tokens.add(topic.substring(beginIndex));
        return tokens;
    }
}
