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
package org.apache.pulsar.io.elasticsearch.client.opensearch;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.http.HttpHost;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.elasticsearch.ElasticSearchConfig;
import org.apache.pulsar.io.elasticsearch.RandomExponentialRetry;
import org.apache.pulsar.io.elasticsearch.client.BulkProcessor;
import org.apache.pulsar.io.elasticsearch.client.RestClient;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.delete.DeleteResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Requests;
import org.opensearch.client.RestClientBuilder;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.CreateIndexResponse;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.builder.SearchSourceBuilder;

@Slf4j
public class OpenSearchHighLevelRestClient extends RestClient implements BulkProcessor {

    private interface DocWriteRequestWithPulsarRecord {

        Record getPulsarRecord();
    }

    private static class IndexRequestWithPulsarRecord extends IndexRequest implements DocWriteRequestWithPulsarRecord {

        private Record pulsarRecord;

        public IndexRequestWithPulsarRecord(String index, Record pulsarRecord) {
            super(index);
            this.pulsarRecord = pulsarRecord;
        }

        @Override
        public Record getPulsarRecord() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static class DeleteRequestWithPulsarRecord extends DeleteRequest implements DocWriteRequestWithPulsarRecord {

        private Record pulsarRecord;

        public DeleteRequestWithPulsarRecord(String index, Record pulsarRecord) {
            super(index);
            this.pulsarRecord = pulsarRecord;
        }

        @Override
        public Record getPulsarRecord() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private RestHighLevelClient client;

    private org.opensearch.action.bulk.BulkProcessor internalBulkProcessor;

    public OpenSearchHighLevelRestClient(ElasticSearchConfig elasticSearchConfig, BulkProcessor.Listener bulkProcessorListener) {
        super(elasticSearchConfig, bulkProcessorListener);
        log.info("ElasticSearch URL {}", config.getElasticSearchUrl());
        final HttpHost[] httpHosts = getHttpHosts();
        RestClientBuilder builder = org.opensearch.client.RestClient.builder(httpHosts).setRequestConfigCallback(builder1 -> builder1.setContentCompressionEnabled(config.isCompressionEnabled()).setConnectionRequestTimeout(config.getConnectionRequestTimeoutInMs()).setConnectTimeout(config.getConnectTimeoutInMs()).setSocketTimeout(config.getSocketTimeoutInMs())).setCompressionEnabled(config.isCompressionEnabled()).setHttpClientConfigCallback(this.configCallback).setFailureListener(new org.opensearch.client.RestClient.FailureListener() {

            @Override
            public void onFailure(org.opensearch.client.Node node) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        client = new RestHighLevelClient(builder);
        if (config.isBulkEnabled()) {
            org.opensearch.action.bulk.BulkProcessor.Builder bulkBuilder = org.opensearch.action.bulk.BulkProcessor.builder((bulkRequest, bulkResponseActionListener) -> client.bulkAsync(bulkRequest, RequestOptions.DEFAULT, bulkResponseActionListener), new org.opensearch.action.bulk.BulkProcessor.Listener() {

                private List<BulkProcessor.BulkOperationRequest> convertBulkRequest(BulkRequest bulkRequest) {
                    return bulkRequest.requests().stream().map(docWriteRequest -> {
                        final Record pulsarRecord;
                        if (docWriteRequest instanceof DocWriteRequestWithPulsarRecord) {
                            DocWriteRequestWithPulsarRecord requestWithId = (DocWriteRequestWithPulsarRecord) docWriteRequest;
                            pulsarRecord = requestWithId.getPulsarRecord();
                        } else {
                            throw new UnsupportedOperationException("Unexpected bulk request of type: " + docWriteRequest.getClass());
                        }
                        return BulkProcessor.BulkOperationRequest.builder().pulsarRecord(pulsarRecord).build();
                    }).collect(Collectors.toList());
                }

                private List<BulkProcessor.BulkOperationResult> convertBulkResponse(BulkResponse bulkRequest) {
                    return Arrays.asList(bulkRequest.getItems()).stream().map(itemResponse -> BulkProcessor.BulkOperationResult.builder().error(itemResponse.getFailureMessage()).index(itemResponse.getIndex()).documentId(itemResponse.getId()).build()).collect(Collectors.toList());
                }

                @Override
                public void beforeBulk(long l, BulkRequest bulkRequest) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void afterBulk(long l, BulkRequest bulkRequest, BulkResponse bulkResponse) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }

                @Override
                public void afterBulk(long l, BulkRequest bulkRequest, Throwable throwable) {
                    throw new UnsupportedOperationException("STUB: not implemented");
                }
            }).setBulkActions(config.getBulkActions()).setBulkSize(new ByteSizeValue(config.getBulkSizeInMb(), ByteSizeUnit.MB)).setConcurrentRequests(config.getBulkConcurrentRequests()).setBackoffPolicy(new RandomExponentialBackoffPolicy(new RandomExponentialRetry(elasticSearchConfig.getMaxRetryTimeInSec()), config.getRetryBackoffInMs(), config.getMaxRetries()));
            if (config.getBulkFlushIntervalInMs() > 0) {
                bulkBuilder.setFlushInterval(new TimeValue(config.getBulkFlushIntervalInMs(), TimeUnit.MILLISECONDS));
            }
            this.internalBulkProcessor = bulkBuilder.build();
        } else {
            this.internalBulkProcessor = null;
        }
    }

    @Override
    public boolean indexExists(String index) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean createIndex(String index) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean deleteIndex(String index) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean indexDocument(String index, String documentId, String documentSource) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean deleteDocument(String index, String documentId) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long totalHits(String indexName) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long totalHits(String indexName, String query) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public SearchResponse search(String indexName) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public SearchResponse search(String indexName, String query) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public BulkProcessor getBulkProcessor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void appendIndexRequest(BulkProcessor.BulkIndexRequest request) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void appendDeleteRequest(BulkProcessor.BulkDeleteRequest request) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void flush() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void closeClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void setClient(RestHighLevelClient client) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void setInternalBulkProcessor(org.opensearch.action.bulk.BulkProcessor internalBulkProcessor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public RestHighLevelClient getClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public org.opensearch.action.bulk.BulkProcessor getInternalBulkProcessor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
