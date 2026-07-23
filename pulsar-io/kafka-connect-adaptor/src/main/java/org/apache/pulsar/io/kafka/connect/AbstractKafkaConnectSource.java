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
package org.apache.pulsar.io.kafka.connect;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import io.confluent.connect.avro.AvroConverter;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.runtime.TaskConfig;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.Converter;
import org.apache.kafka.connect.storage.OffsetBackingStore;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.apache.kafka.connect.storage.OffsetStorageReaderImpl;
import org.apache.kafka.connect.storage.OffsetStorageWriter;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.core.Source;
import org.apache.pulsar.io.core.SourceContext;
import org.apache.pulsar.io.kafka.connect.schema.KafkaSchemaWrappedSchema;

/**
 * A pulsar source that runs.
 */
@Slf4j
public abstract class AbstractKafkaConnectSource<T> implements Source<T> {

    // kafka connect related variables
    private SourceTaskContext sourceTaskContext;

    private SourceConnector connector;

    @Getter
    private SourceTask sourceTask;

    public Converter keyConverter;

    public Converter valueConverter;

    // pulsar io related variables
    private Iterator<SourceRecord> currentBatch = null;

    private OffsetBackingStore offsetStore;

    private OffsetStorageReader offsetReader;

    private String topicNamespace;

    @Getter
    public OffsetStorageWriter offsetWriter;

    // number of outstandingRecords that have been polled but not been acked
    private final AtomicInteger outstandingRecords = new AtomicInteger(0);

    private final AtomicBoolean flushing = new AtomicBoolean(false);

    private final AtomicReference<CompletableFuture<Void>> flushFutureRef = new AtomicReference<>();

    public static final String CONNECTOR_CLASS = "kafkaConnectorSourceClass";

    @Override
    public void open(Map<String, Object> config, SourceContext sourceContext) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void onOffsetsFlushed(Throwable error, CompletableFuture<Void> snapshotFlushFuture) {
        if (error != null) {
            log.error("Failed to flush offsets to storage: ", error);
            offsetWriter.cancelFlush();
            snapshotFlushFuture.completeExceptionally(new Exception("No Offsets Added Error", error));
            return;
        }
        try {
            sourceTask.commit();
            if (log.isDebugEnabled()) {
                log.debug("Finished flushing offsets to storage");
            }
            snapshotFlushFuture.complete(null);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            log.warn("Flush interrupted, cancelling", ie);
            offsetWriter.cancelFlush();
            snapshotFlushFuture.completeExceptionally(new Exception("Failed to commit offsets", ie));
        } catch (Throwable t) {
            log.warn("Flush failed, cancelling", t);
            offsetWriter.cancelFlush();
            snapshotFlushFuture.completeExceptionally(new Exception("Failed to commit offsets", t));
        }
    }

    private void triggerOffsetsFlushIfNeeded() {
        final CompletableFuture<Void> snapshotFlushFuture = flushFutureRef.get();
        // Only flush when we have a batch in flight, nothing outstanding, and a pending future
        if (snapshotFlushFuture == null || snapshotFlushFuture.isDone() || outstandingRecords.get() != 0) {
            return;
        }
        if (!flushing.compareAndSet(false, true)) {
            // someone else is flushing
            return;
        }
        try {
            if (offsetWriter.beginFlush()) {
                offsetWriter.doFlush((error, ignored) -> {
                    try {
                        onOffsetsFlushed(error, snapshotFlushFuture);
                    } finally {
                        flushing.set(false);
                    }
                });
            } else {
                try {
                    onOffsetsFlushed(null, snapshotFlushFuture);
                } finally {
                    flushing.set(false);
                }
            }
        } catch (ConnectException alreadyFlushing) {
            // Another thread initiated the flush; let their callback complete the future.
            // Keep 'flushing' = true until read() finalizes the batch.
        } catch (Exception t) {
            try {
                onOffsetsFlushed(t, snapshotFlushFuture);
            } finally {
                flushing.set(false);
            }
        }
    }

    @Override
    public synchronized Record<T> read() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public abstract AbstractKafkaSourceRecord<T> processSourceRecord(SourceRecord srcRecord);

    private static final Optional<Long> RECORD_SEQUENCE = Optional.empty();

    public abstract class AbstractKafkaSourceRecord<T> implements Record {

        @Getter
        Optional<String> key;

        @Getter
        T value;

        @Getter
        Optional<String> topicName;

        @Getter
        Optional<Long> eventTime;

        @Getter
        Optional<String> partitionId;

        @Getter
        Optional<String> destinationTopic;

        @Getter
        Optional<Integer> partitionIndex;

        KafkaSchemaWrappedSchema keySchema;

        KafkaSchemaWrappedSchema valueSchema;

        AbstractKafkaSourceRecord(SourceRecord srcRecord) {
            String topic = srcRecord.topic();
            if (topic.contains("://")) {
                try {
                    TopicName.get(topic);
                    this.destinationTopic = Optional.of(topic);
                } catch (IllegalArgumentException e) {
                    this.destinationTopic = Optional.of("persistent://" + topicNamespace + "/" + topic);
                }
            } else {
                this.destinationTopic = Optional.of("persistent://" + topicNamespace + "/" + topic);
            }
            this.partitionIndex = Optional.ofNullable(srcRecord.kafkaPartition());
        }

        @Override
        public Optional<Long> getRecordSequence() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        Map<String, String> properties = Collections.emptyMap();

        @Override
        public Map<String, String> getProperties() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public boolean isEmpty() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void ack() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void fail() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
