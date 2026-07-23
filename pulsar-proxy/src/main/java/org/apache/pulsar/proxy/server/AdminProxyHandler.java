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
package org.apache.pulsar.proxy.server;

import static org.apache.commons.lang3.StringUtils.isBlank;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.web.AuthenticationFilter;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.util.PulsarSslConfiguration;
import org.apache.pulsar.common.util.PulsarSslFactory;
import org.apache.pulsar.policies.data.loadbalancer.ServiceLookupData;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.ProtocolHandlers;
import org.eclipse.jetty.client.RedirectProtocolHandler;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.client.Response;
import org.eclipse.jetty.client.transport.HttpClientTransportOverHTTP;
import org.eclipse.jetty.ee8.proxy.ProxyServlet;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.util.BufferUtil;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class AdminProxyHandler extends ProxyServlet {

    private static final Logger LOG = LoggerFactory.getLogger(AdminProxyHandler.class);

    private static final String ORIGINAL_PRINCIPAL_HEADER = "X-Original-Principal";

    public static final String INIT_PARAM_REQUEST_BUFFER_SIZE = "requestBufferSize";

    private static final Set<String> functionRoutes = new HashSet<>(Arrays.asList("/admin/v3/function", "/admin/v2/function", "/admin/function", "/admin/v3/source", "/admin/v2/source", "/admin/source", "/admin/v3/sink", "/admin/v2/sink", "/admin/sink", "/admin/v2/worker", "/admin/v2/worker-stats", "/admin/worker", "/admin/worker-stats"));

    private final ProxyConfiguration config;

    private final BrokerDiscoveryProvider discoveryProvider;

    private final Authentication proxyClientAuthentication;

    private final String brokerWebServiceUrl;

    private final String functionWorkerWebServiceUrl;

    private PulsarSslFactory pulsarSslFactory;

    private ScheduledExecutorService sslContextRefresher;

    AdminProxyHandler(ProxyConfiguration config, BrokerDiscoveryProvider discoveryProvider, Authentication proxyClientAuthentication) {
        this.config = config;
        this.discoveryProvider = discoveryProvider;
        this.proxyClientAuthentication = proxyClientAuthentication;
        this.brokerWebServiceUrl = config.isTlsEnabledWithBroker() ? config.getBrokerWebServiceURLTLS() : config.getBrokerWebServiceURL();
        this.functionWorkerWebServiceUrl = config.isTlsEnabledWithBroker() ? config.getFunctionWorkerWebServiceURLTLS() : config.getFunctionWorkerWebServiceURL();
        if (config.isTlsEnabledWithBroker()) {
            this.pulsarSslFactory = createPulsarSslFactory();
            this.sslContextRefresher = Executors.newSingleThreadScheduledExecutor(new ExecutorProvider.ExtendedThreadFactory("pulsar-proxy-admin-handler-ssl-refresh"));
            if (config.getTlsCertRefreshCheckDurationSec() > 0) {
                this.sslContextRefresher.scheduleWithFixedDelay(this::refreshSslContext, config.getTlsCertRefreshCheckDurationSec(), config.getTlsCertRefreshCheckDurationSec(), TimeUnit.SECONDS);
            }
        }
    }

    @Override
    protected HttpClient createHttpClient() throws ServletException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void customizeHttpClient(HttpClient httpClient) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * A {@link RedirectProtocolHandler} that does not abort the in-flight request when a redirect
     * response is received.
     *
     * <p>Jetty's default {@link RedirectProtocolHandler#onSuccess(Response)} aborts a request that
     * still has a body to send when a redirect status is received, raising
     * {@code HttpRequestException: "Aborting request after receiving a NNN response"}. When a broker
     * returns a 307 (to redirect an admin request to the bundle-owner broker) before the proxy has
     * finished streaming the request body, that abort can race ahead of the redirect continuation in
     * {@link RedirectProtocolHandler#onComplete} and surface to the proxy as a spurious HTTP 502 Bad
     * Gateway. The redirect itself is driven by {@code onComplete} from the response (its status and
     * {@code Location} header) and does not depend on the abort, so skipping it lets the redirect
     * always be followed on a fresh request (with the body replayed by
     * {@link ReplayableProxyContentProvider}), which is the behavior this proxy needs.
     */
    static class NonAbortingRedirectProtocolHandler extends RedirectProtocolHandler {

        NonAbortingRedirectProtocolHandler(HttpClient client) {
            super(client);
        }

        @Override
        public void onSuccess(Response response) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    // This class allows the request body to be replayed, the default implementation
    // does not
    protected class ReplayableProxyContentProvider extends ProxyInputStreamRequestContent {

        static final int MIN_REPLAY_BODY_BUFFER_SIZE = 64;

        private boolean eofReached = false;

        private boolean bodyBufferMaxSizeReached = false;

        private final ByteBuffer bodyBuffer;

        protected ReplayableProxyContentProvider(HttpServletRequest request, HttpServletResponse response, Request proxyRequest, InputStream input, int httpInputMaxReplayBufferSize) {
            super(request, response, proxyRequest, input);
            bodyBuffer = ByteBuffer.allocate(Math.min(Math.max(request.getContentLength(), MIN_REPLAY_BODY_BUFFER_SIZE), httpInputMaxReplayBufferSize));
        }

        @Override
        public Content.Chunk read() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public boolean rewind() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static class JettyHttpClient extends HttpClient {

        private static final int NUMBER_OF_SELECTOR_THREADS = 1;

        public JettyHttpClient() {
            super(new HttpClientTransportOverHTTP(NUMBER_OF_SELECTOR_THREADS));
        }

        public JettyHttpClient(SslContextFactory.Client sslContextFactory) {
            super(new HttpClientTransportOverHTTP(NUMBER_OF_SELECTOR_THREADS));
            setSslContextFactory(sslContextFactory);
        }

        @Override
        protected Request copyRequest(Request oldRequest, URI newURI) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    protected Request.Content proxyRequestContent(HttpServletRequest request, HttpServletResponse response, Request proxyRequest) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected HttpClient newHttpClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String getWebServiceUrl() throws PulsarServerException {
        if (isBlank(brokerWebServiceUrl)) {
            ServiceLookupData availableBroker = discoveryProvider.nextBroker();
            if (config.isTlsEnabledWithBroker()) {
                return availableBroker.getWebServiceUrlTls();
            } else {
                return availableBroker.getWebServiceUrl();
            }
        } else {
            return brokerWebServiceUrl;
        }
    }

    @Override
    protected String rewriteTarget(HttpServletRequest request) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void addProxyHeaders(HttpServletRequest clientRequest, Request proxyRequest) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class Client extends SslContextFactory.Client {

        private final PulsarSslFactory sslFactory;

        public Client(PulsarSslFactory sslFactory) {
            super();
            this.sslFactory = sslFactory;
        }

        @Override
        public SSLContext getSslContext() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected PulsarSslConfiguration buildSslConfiguration(AuthenticationDataProvider authData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PulsarSslFactory createPulsarSslFactory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void refreshSslContext() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void destroy() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
