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
package org.apache.pulsar.io.debezium;

import static org.apache.commons.lang3.StringUtils.isBlank;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import io.debezium.annotation.ThreadSafe;
import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.document.DocumentReader;
import io.debezium.relational.history.AbstractSchemaHistory;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.HistoryRecordComparator;
import io.debezium.relational.history.SchemaHistory;
import io.debezium.relational.history.SchemaHistoryException;
import io.debezium.relational.history.SchemaHistoryListener;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;

/**
 * A {@link SchemaHistory} implementation that records schema changes as normal pulsar messages on the specified
 * topic, and that recovers the history by establishing a Kafka Consumer re-processing all messages on that topic.
 */
@Slf4j
@ThreadSafe
public final class PulsarSchemaHistory extends AbstractSchemaHistory {

    public static final Field TOPIC = Field.create(CONFIGURATION_FIELD_PREFIX_STRING + "pulsar.topic").withDisplayName("Schema history topic name").withType(Type.STRING).withWidth(Width.LONG).withImportance(Importance.HIGH).withDescription("The name of the topic for the database schema history").withValidation(Field::isRequired);

    public static final Field SERVICE_URL = Field.create(CONFIGURATION_FIELD_PREFIX_STRING + "pulsar.service.url").withDisplayName("Pulsar service url").withType(Type.STRING).withWidth(Width.LONG).withImportance(Importance.HIGH).withDescription("Pulsar service url").withValidation(Field::isOptional);

    public static final Field CLIENT_BUILDER = Field.create(CONFIGURATION_FIELD_PREFIX_STRING + "pulsar.client.builder").withDisplayName("Pulsar client builder").withType(Type.STRING).withWidth(Width.LONG).withImportance(Importance.HIGH).withDescription("Pulsar client builder").withValidation(Field::isOptional);

    public static final Field READER_CONFIG = Field.create(CONFIGURATION_FIELD_PREFIX_STRING + "pulsar.reader.config").withDisplayName("Extra configs of the reader").withType(Type.STRING).withWidth(Width.LONG).withImportance(Importance.HIGH).withDescription("The configs of the reader for the database schema history topic, " + "in the form of a JSON string with key-value pairs").withDefault((String) null).withValidation(Field::isOptional);

    public static final Field.Set ALL_FIELDS = Field.setOf(TOPIC, SERVICE_URL, CLIENT_BUILDER, SchemaHistory.NAME, READER_CONFIG);

    private final ObjectMapper mapper = new ObjectMapper();

    private final DocumentReader reader = DocumentReader.defaultReader();

    private String topicName;

    private Map<String, Object> readerConfigMap = new HashMap<>();

    private String dbHistoryName;

    private ClientBuilder clientBuilder;

    private volatile PulsarClient pulsarClient;

    private volatile Producer<String> producer;

    @Override
    public void configure(Configuration config, HistoryRecordComparator comparator, SchemaHistoryListener listener, boolean useCatalogBeforeSchema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initializeStorage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void setupClientIfNeeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void setupProducerIfNeeded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void start() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void storeRecord(HistoryRecord record) throws SchemaHistoryException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void stop() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void recoverRecords(Consumer<HistoryRecord> records) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean exists() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean storageExists() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    Reader<String> createHistoryReader() throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
