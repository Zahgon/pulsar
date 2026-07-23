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
package org.apache.pulsar.client.impl;

import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lombok.Data;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.ControlledClusterFailoverBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.ServiceUrlProvider;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.asynchttpclient.AsyncHttpClient;
import org.asynchttpclient.AsyncHttpClientConfig;
import org.asynchttpclient.BoundRequestBuilder;
import org.asynchttpclient.DefaultAsyncHttpClient;
import org.asynchttpclient.DefaultAsyncHttpClientConfig;
import org.asynchttpclient.Request;
import org.asynchttpclient.Response;
import org.asynchttpclient.channel.DefaultKeepAliveStrategy;
import org.jspecify.annotations.Nullable;

/**
 * A service URL provider that fetches controlled failover configuration from an external HTTP service
 * and updates the Pulsar client when the returned configuration changes.
 *
 * <p>Each instance is tied to the lifecycle of one {@link PulsarClient}. Once initialized by a
 * Pulsar client, it must not be reused by another client. Create a new provider instance for each
 * Pulsar client.
 */
@Slf4j
public class ControlledClusterFailover implements ServiceUrlProvider {

    private static final int DEFAULT_CONNECT_TIMEOUT_IN_SECONDS = 10;

    private static final int DEFAULT_READ_TIMEOUT_IN_SECONDS = 30;

    private static final int DEFAULT_MAX_REDIRECTS = 20;

    private final Map<String, String> headers;

    private final String urlProvider;

    private PulsarClientImpl pulsarClient;

    private volatile String currentPulsarServiceUrl;

    private volatile ControlledConfiguration currentControlledConfiguration;

    private final ScheduledExecutorService executor;

    private final long interval;

    private AsyncHttpClient httpClient;

    private BoundRequestBuilder requestBuilder;

    private ControlledClusterFailover(ControlledClusterFailoverBuilderImpl builder) throws IOException {
        this.currentPulsarServiceUrl = builder.defaultServiceUrl;
        this.interval = builder.interval;
        this.executor = Executors.newSingleThreadScheduledExecutor(new ExecutorProvider.ExtendedThreadFactory("pulsar-service-provider"));
        urlProvider = builder.urlProvider;
        if (builder.header != null && !builder.header.isEmpty()) {
            headers = new LinkedHashMap<>(builder.header);
        } else {
            headers = Collections.emptyMap();
        }
    }

    private AsyncHttpClient buildHttpClient() {
        DefaultAsyncHttpClientConfig.Builder confBuilder = new DefaultAsyncHttpClientConfig.Builder();
        confBuilder.setCookieStore(null);
        confBuilder.setUseProxyProperties(true);
        confBuilder.setFollowRedirect(true);
        confBuilder.setMaxRedirects(DEFAULT_MAX_REDIRECTS);
        confBuilder.setConnectTimeout(DEFAULT_CONNECT_TIMEOUT_IN_SECONDS * 1000);
        confBuilder.setReadTimeout(DEFAULT_READ_TIMEOUT_IN_SECONDS * 1000);
        confBuilder.setUserAgent(String.format("Pulsar-Java-v%s", PulsarVersion.getVersion()));
        confBuilder.setKeepAliveStrategy(new DefaultKeepAliveStrategy() {

            @Override
            public boolean keepAlive(InetSocketAddress remoteAddress, Request ahcRequest, HttpRequest request, HttpResponse response) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        confBuilder.setNettyTimer(pulsarClient.timer());
        confBuilder.setEventLoopGroup(pulsarClient.eventLoopGroup());
        AsyncHttpClientConfig config = confBuilder.build();
        return new DefaultAsyncHttpClient(config);
    }

    @Override
    public synchronized void initialize(PulsarClient client) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getCurrentPulsarServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    protected BoundRequestBuilder getRequestBuilder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected ControlledConfiguration fetchControlledConfiguration() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Data
    protected static class ControlledConfiguration {

        private String serviceUrl;

        private String tlsTrustCertsFilePath;

        private String authPluginClassName;

        private String authParamsString;

        public String toJson() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    public String getServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class ControlledClusterFailoverBuilderImpl implements ControlledClusterFailoverBuilder {

        private String defaultServiceUrl;

        private String urlProvider;

        private Map<String, String> header = null;

        private long interval = 30_000;

        @Override
        public ControlledClusterFailoverBuilder defaultServiceUrl(@NonNull String serviceUrl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ControlledClusterFailoverBuilder urlProvider(@NonNull String urlProvider) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ControlledClusterFailoverBuilder urlProviderHeader(Map<String, String> header) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ControlledClusterFailoverBuilder checkInterval(long interval, @NonNull TimeUnit timeUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ServiceUrlProvider build() throws IOException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public static void checkArgument(boolean expression, @Nullable Object errorMessage) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static ControlledClusterFailoverBuilder builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
