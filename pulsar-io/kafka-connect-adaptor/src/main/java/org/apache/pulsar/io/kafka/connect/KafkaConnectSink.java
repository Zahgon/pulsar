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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkConnector;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.SinkContext;
import org.apache.pulsar.io.kafka.connect.schema.KafkaConnectData;
import org.apache.pulsar.io.kafka.connect.schema.PulsarSchemaToKafkaSchema;

@Slf4j
public class KafkaConnectSink implements Sink<GenericObject> {

    private boolean unwrapKeyValueIfAvailable;

    private PulsarKafkaSinkContext sinkContext;

    @VisibleForTesting
    PulsarKafkaSinkTaskContext taskContext;

    private SinkConnector connector;

    private SinkTask task;

    private long maxBatchSize;

    private final AtomicLong currentBatchSize = new AtomicLong(0L);

    private long lingerMs;

    private final ScheduledExecutorService scheduledExecutor = Executors.newSingleThreadScheduledExecutor(new ThreadFactoryBuilder().setNameFormat("pulsar-io-kafka-adaptor-sink-flush-%d").build());

    @VisibleForTesting
    protected final ConcurrentLinkedDeque<Record<GenericObject>> pendingFlushQueue = new ConcurrentLinkedDeque<>();

    private final AtomicBoolean isFlushRunning = new AtomicBoolean(false);

    private volatile boolean isRunning = false;

    private final Properties props = new Properties();

    private PulsarKafkaConnectSinkConfig kafkaSinkConfig;

    protected String topicName;

    protected boolean useOptionalPrimitives;

    private boolean sanitizeTopicName = false;

    // Thi is a workaround for https://github.com/apache/pulsar/issues/19922
    private boolean collapsePartitionedTopics = false;

    private final Cache<String, String> sanitizedTopicCache = CacheBuilder.newBuilder().maximumSize(1000).expireAfterAccess(30, TimeUnit.MINUTES).build();

    // Can't really safely expire these entries.  If we do, we could end up with
    // a sanitized topic name that used in e.g. resume() after a long pause but can't be
    // // re-resolved into a form usable for Pulsar.
    private final Cache<String, String> desanitizedTopicCache = CacheBuilder.newBuilder().build();

    private int maxBatchBitsForOffset = 12;

    private boolean useIndexAsOffset = true;

    @Override
    public void write(Record<GenericObject> sourceRecord) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void open(Map<String, Object> config, SinkContext ctx) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void flushIfNeeded(boolean force) {
        if (isFlushRunning.get()) {
            return;
        }
        if (force || currentBatchSize.get() >= maxBatchSize) {
            scheduledExecutor.submit(this::flush);
        }
    }

    // flush always happens on the same thread
    public void flush() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static boolean areMapsEqual(Map<TopicPartition, OffsetAndMetadata> first, Map<TopicPartition, OffsetAndMetadata> second) {
        if (first.size() != second.size()) {
            return false;
        }
        return first.entrySet().stream().allMatch(e -> e.getValue().equals(second.get(e.getKey())));
    }

    @VisibleForTesting
    protected void ackUntil(Record<GenericObject> lastNotFlushed, Map<TopicPartition, OffsetAndMetadata> committedOffsets, java.util.function.Consumer<Record<GenericObject>> cb) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private long getMessageOffset(Record<GenericObject> sourceRecord) {
        if (sourceRecord.getMessage().isPresent()) {
            // Use index added by org.apache.pulsar.common.intercept.AppendIndexMetadataInterceptor if present.
            // Requires exposingBrokerEntryMetadataToClientEnabled=true on brokers.
            if (useIndexAsOffset && sourceRecord.getMessage().get().hasIndex()) {
                return sourceRecord.getMessage().get().getIndex().orElse(-1L);
            }
            MessageId messageId = sourceRecord.getMessage().get().getMessageId();
            // sourceRecord.getRecordSequence() is not unique
            // for the messages from the same batch.
            // Special case for FunctionCommon.getSequenceId()
            if (maxBatchBitsForOffset > 0) {
                BatchMessageSequenceRef messageSequenceRef = getMessageSequenceRefForBatchMessage(messageId);
                if (messageSequenceRef != null) {
                    long ledgerId = messageSequenceRef.getLedgerId();
                    long entryId = messageSequenceRef.getEntryId();
                    if (entryId > (1 << (28 - maxBatchBitsForOffset))) {
                        log.error("EntryId of the message {} over max, chance of duplicate offsets", entryId);
                    }
                    int batchIdx = messageSequenceRef.getBatchIdx();
                    if (batchIdx < 0) {
                        // Should not happen unless data corruption
                        log.error("BatchIdx {} of the message is negative, chance of duplicate offsets", batchIdx);
                        batchIdx = 0;
                    }
                    if (batchIdx > (1 << maxBatchBitsForOffset)) {
                        log.error("BatchIdx of the message {} over max, chance of duplicate offsets", batchIdx);
                    }
                    // Combine entry id and batchIdx
                    entryId = (entryId << maxBatchBitsForOffset) | batchIdx;
                    // The same as FunctionCommon.getSequenceId():
                    // Combine ledger id and entry id to form offset
                    // Use less than 32 bits to represent entry id since it will get
                    // rolled over way before overflowing the max int range
                    long offset = (ledgerId << 28) | entryId;
                    return offset;
                }
            }
        }
        return sourceRecord.getRecordSequence().orElse(-1L);
    }

    @Getter
    @AllArgsConstructor
    static class BatchMessageSequenceRef {

        long ledgerId;

        long entryId;

        int batchIdx;
    }

    private static Method getMethodOfMessageId(MessageId messageId, String name) throws NoSuchMethodException {
        Class<?> clazz = messageId.getClass();
        NoSuchMethodException firstException = null;
        while (clazz != null) {
            try {
                return clazz.getDeclaredMethod(name);
            } catch (NoSuchMethodException e) {
                if (firstException == null) {
                    firstException = e;
                }
                clazz = clazz.getSuperclass();
            }
        }
        assert firstException != null;
        throw firstException;
    }

    @VisibleForTesting
    static BatchMessageSequenceRef getMessageSequenceRefForBatchMessage(MessageId messageId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("rawtypes")
    protected SinkRecord toSinkRecord(Record<GenericObject> sourceRecord) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected long currentOffset(String topic, int partition) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Replace all non-letter, non-digit characters with underscore.
    // Append underscore in front of name if it does not begin with alphabet or underscore.
    protected String sanitizeNameIfNeeded(String name, boolean sanitize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
