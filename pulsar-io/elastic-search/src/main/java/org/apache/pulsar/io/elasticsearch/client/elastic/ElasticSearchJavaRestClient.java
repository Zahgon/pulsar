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
package org.apache.pulsar.io.elasticsearch.client.elastic;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.Result;
import co.elastic.clients.elasticsearch.core.DeleteRequest;
import co.elastic.clients.elasticsearch.core.DeleteResponse;
import co.elastic.clients.elasticsearch.core.IndexRequest;
import co.elastic.clients.elasticsearch.core.IndexResponse;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.indices.CreateIndexRequest;
import co.elastic.clients.elasticsearch.indices.CreateIndexResponse;
import co.elastic.clients.elasticsearch.indices.DeleteIndexRequest;
import co.elastic.clients.elasticsearch.indices.ExistsRequest;
import co.elastic.clients.elasticsearch.indices.IndexSettings;
import co.elastic.clients.elasticsearch.indices.RefreshRequest;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.ElasticsearchTransport;
import co.elastic.clients.transport.rest_client.RestClientTransport;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import lombok.extern.slf4j.Slf4j;
import org.apache.http.HttpHost;
import org.apache.pulsar.io.elasticsearch.ElasticSearchConfig;
import org.apache.pulsar.io.elasticsearch.client.BulkProcessor;
import org.apache.pulsar.io.elasticsearch.client.RestClient;
import org.elasticsearch.client.Node;
import org.elasticsearch.client.RestClientBuilder;

@Slf4j
public class ElasticSearchJavaRestClient extends RestClient {

    private final ElasticsearchClient client;

    private final ObjectMapper objectMapper = new ObjectMapper().configure(SerializationFeature.INDENT_OUTPUT, false).setSerializationInclusion(JsonInclude.Include.ALWAYS);

    private BulkProcessor bulkProcessor;

    private ElasticsearchTransport transport;

    @VisibleForTesting
    public void setBulkProcessor(BulkProcessor bulkProcessor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void setTransport(ElasticsearchTransport transport) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ElasticSearchJavaRestClient(ElasticSearchConfig elasticSearchConfig, BulkProcessor.Listener bulkProcessorListener) {
        super(elasticSearchConfig, bulkProcessorListener);
        log.info("ElasticSearch URL {}", config.getElasticSearchUrl());
        final HttpHost[] httpHosts = getHttpHosts();
        RestClientBuilder builder = org.elasticsearch.client.RestClient.builder(httpHosts).setRequestConfigCallback(builder1 -> builder1.setContentCompressionEnabled(config.isCompressionEnabled()).setConnectionRequestTimeout(config.getConnectionRequestTimeoutInMs()).setConnectTimeout(config.getConnectTimeoutInMs()).setSocketTimeout(config.getSocketTimeoutInMs())).setCompressionEnabled(config.isCompressionEnabled()).setHttpClientConfigCallback(this.configCallback).setFailureListener(new org.elasticsearch.client.RestClient.FailureListener() {

            public void onFailure(Node node) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        transport = new RestClientTransport(builder.build(), new JacksonJsonpMapper(objectMapper));
        client = new ElasticsearchClient(transport);
        if (elasticSearchConfig.isBulkEnabled()) {
            bulkProcessor = new ElasticBulkProcessor(elasticSearchConfig, client, bulkProcessorListener);
        } else {
            bulkProcessor = null;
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
    public boolean deleteDocument(String index, String documentId) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean indexDocument(String index, String documentId, String documentSource) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public SearchResponse<Map> search(String indexName) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public SearchResponse<Map> search(String indexName, String query) throws IOException {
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

    @Override
    public BulkProcessor getBulkProcessor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void closeClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public ElasticsearchClient getClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public ElasticsearchTransport getTransport() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
