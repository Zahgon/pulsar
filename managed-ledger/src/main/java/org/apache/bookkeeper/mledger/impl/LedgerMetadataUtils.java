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
package org.apache.bookkeeper.mledger.impl;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.bookkeeper.client.EnsemblePlacementPolicy;
import org.apache.bookkeeper.common.util.JsonUtil.ParseJsonException;
import org.apache.pulsar.common.policies.data.EnsemblePlacementPolicyConfig;

/**
 * Utilities for managing BookKeeper Ledgers custom metadata.
 */
public final class LedgerMetadataUtils {

    public static final String METADATA_PROPERTY_APPLICATION = "application";

    public static final byte[] METADATA_PROPERTY_APPLICATION_PULSAR = "pulsar".getBytes(StandardCharsets.UTF_8);

    public static final String METADATA_PROPERTY_COMPONENT = "component";

    public static final byte[] METADATA_PROPERTY_COMPONENT_MANAGED_LEDGER = "managed-ledger".getBytes(StandardCharsets.UTF_8);

    public static final byte[] METADATA_PROPERTY_COMPONENT_COMPACTED_LEDGER = "compacted-ledger".getBytes(StandardCharsets.UTF_8);

    public static final byte[] METADATA_PROPERTY_COMPONENT_SCHEMA = "schema".getBytes(StandardCharsets.UTF_8);

    public static final byte[] METADATA_PROPERTY_COMPONENT_DELAYED_INDEX_BUCKET = "delayed-index-bucket".getBytes(StandardCharsets.UTF_8);

    public static final String METADATA_PROPERTY_MANAGED_LEDGER_NAME = "pulsar/managed-ledger";

    public static final String METADATA_PROPERTY_CURSOR_NAME = "pulsar/cursor";

    public static final String METADATA_PROPERTY_COMPACTEDTOPIC = "pulsar/compactedTopic";

    public static final String METADATA_PROPERTY_COMPACTEDTO = "pulsar/compactedTo";

    public static final String METADATA_PROPERTY_SCHEMAID = "pulsar/schemaId";

    public static final String METADATA_PROPERTY_DELAYED_INDEX_BUCKET_KEY = "pulsar/delayedIndexBucketKey";

    public static final String METADATA_PROPERTY_DELAYED_INDEX_TOPIC = "pulsar/delayedIndexTopic";

    public static final String METADATA_PROPERTY_DELAYED_INDEX_CURSOR = "pulsar/delayedIndexCursor";

    static Map<String, byte[]> buildBaseManagedLedgerMetadata(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static Map<String, byte[]> buildAdditionalMetadataForCursor(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Map<String, byte[]> buildMetadataForCompactedLedger(String compactedTopic, byte[] compactedToMessageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Map<String, byte[]> buildMetadataForSchema(String schemaId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Map<String, byte[]> buildMetadataForDelayedIndexBucket(String bucketKey, String topicName, String cursorName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static Map<String, byte[]> buildMetadataForPlacementPolicyConfig(Class<? extends EnsemblePlacementPolicy> className, Map<String, Object> properties) throws EnsemblePlacementPolicyConfig.ParseEnsemblePlacementPolicyConfigException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private LedgerMetadataUtils() {
    }
}
