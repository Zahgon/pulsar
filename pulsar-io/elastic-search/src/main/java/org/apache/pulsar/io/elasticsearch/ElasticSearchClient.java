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
package org.apache.pulsar.io.elasticsearch;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.core.SinkContext;
import org.apache.pulsar.io.elasticsearch.client.BulkProcessor;
import org.apache.pulsar.io.elasticsearch.client.RestClient;
import org.apache.pulsar.io.elasticsearch.client.RestClientFactory;

@Slf4j
public class ElasticSearchClient implements AutoCloseable {

    static final String[] MALFORMED_ERRORS = { "mapper_parsing_exception", "action_request_validation_exception", "illegal_argument_exception" };

    private ElasticSearchConfig config;

    private RestClient client;

    private final RandomExponentialRetry backoffRetry;

    final Set<String> indexCache = new HashSet<>();

    final Map<String, String> topicToIndexCache = new HashMap<>();

    final AtomicReference<State> state = new AtomicReference<>(State.Open);

    private final IndexNameFormatter indexNameFormatter;

    enum State {

        Open, Failed, Closed
    }

    final SinkContext sinkContext;

    public ElasticSearchClient(ElasticSearchConfig elasticSearchConfig, SinkContext sinkContext) {
        this.config = elasticSearchConfig;
        this.sinkContext = sinkContext;
        if (this.config.getIndexName() != null) {
            this.indexNameFormatter = new IndexNameFormatter(this.config.getIndexName());
        } else {
            this.indexNameFormatter = null;
        }
        final BulkProcessor.Listener bulkListener = new BulkProcessor.Listener() {

            @Override
            public void afterBulk(long executionId, List<BulkProcessor.BulkOperationRequest> bulkOperationList, List<BulkProcessor.BulkOperationResult> results) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void afterBulk(long executionId, List<BulkProcessor.BulkOperationRequest> bulkOperationList, Throwable throwable) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };
        this.backoffRetry = new RandomExponentialRetry(elasticSearchConfig.getMaxRetryTimeInSec());
        this.client = retry(() -> RestClientFactory.createClient(config, bulkListener), -1, "client creation");
        state.set(State.Open);
    }

    void failed(Exception e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void checkForIrrecoverableError(Record<?> record, BulkProcessor.BulkOperationResult result) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void bulkIndex(Record record, Pair<String, String> idAndDoc) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean indexDocument(Record<GenericObject> record, Pair<String, String> idAndDoc) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void bulkDelete(Record<GenericObject> record, String id) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean deleteDocument(Record<GenericObject> record, String id) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void flush() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void setClient(RestClient client) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkState() {
        if (state.get() != State.Open) {
            throw new IllegalStateException(String.format("Elasticsearch client is in %s state", state.get().name()));
        }
    }

    private void checkIndexExists(Record<GenericObject> record) throws IOException {
        if (!config.isCreateIndexIfNeeded()) {
            return;
        }
        String indexName = indexName(record);
        if (!indexCache.contains(indexName)) {
            synchronized (this) {
                if (!indexCache.contains(indexName)) {
                    createIndexIfNeeded(indexName);
                    indexCache.add(indexName);
                }
            }
        }
    }

    String indexName(Record<GenericObject> record) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public String topicToIndexName(String topicName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public boolean createIndexIfNeeded(String indexName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean indexExists(final String indexName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T> T retry(Callable<T> callable, String source) {
        return retry(callable, config.getMaxRetries(), source);
    }

    private <T> T retry(Callable<T> callable, int maxRetries, String source) {
        try {
            return backoffRetry.retry(callable, maxRetries, config.getRetryBackoffInMs(), source);
        } catch (Exception e) {
            log.error("error in command {} wth retry", source, e);
            throw new ElasticSearchConnectionException(source + " failed", e);
        }
    }

    RestClient getRestClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
