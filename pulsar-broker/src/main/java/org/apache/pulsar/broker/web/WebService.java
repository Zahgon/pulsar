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
package org.apache.pulsar.broker.web;

import io.prometheus.client.CollectorRegistry;
import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import javax.servlet.DispatcherType;
import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.FilterConfig;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletResponse;
import lombok.Getter;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.intercept.BrokerInterceptors;
import org.apache.pulsar.common.util.PulsarSslConfiguration;
import org.apache.pulsar.common.util.PulsarSslFactory;
import org.apache.pulsar.jetty.metrics.JettyStatisticsCollector;
import org.apache.pulsar.jetty.tls.JettySslContextFactory;
import org.eclipse.jetty.ee8.nested.ContextHandler;
import org.eclipse.jetty.ee8.nested.ResourceHandler;
import org.eclipse.jetty.ee8.servlet.FilterHolder;
import org.eclipse.jetty.ee8.servlet.ServletContextHandler;
import org.eclipse.jetty.ee8.servlet.ServletHolder;
import org.eclipse.jetty.ee8.websocket.server.JettyWebSocketServlet;
import org.eclipse.jetty.ee8.websocket.server.config.JettyWebSocketServletContainerInitializer;
import org.eclipse.jetty.http.UriCompliance;
import org.eclipse.jetty.server.ConnectionFactory;
import org.eclipse.jetty.server.ForwardedRequestCustomizer;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.NetworkConnectionLimit;
import org.eclipse.jetty.server.ProxyConnectionFactory;
import org.eclipse.jetty.server.RequestLog;
import org.eclipse.jetty.server.SecureRequestCustomizer;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.ContextHandlerCollection;
import org.eclipse.jetty.server.handler.DefaultHandler;
import org.eclipse.jetty.server.handler.QoSHandler;
import org.eclipse.jetty.server.handler.StatisticsHandler;
import org.eclipse.jetty.util.resource.ResourceFactory;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.glassfish.jersey.media.multipart.MultiPartFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Web Service embedded into Pulsar.
 */
public class WebService implements AutoCloseable {

    private static final String MATCH_ALL = "/*";

    public static final String ATTRIBUTE_PULSAR_NAME = "pulsar";

    public static final String HANDLER_CACHE_CONTROL = "max-age=3600";

    private final PulsarService pulsar;

    private final Server server;

    private final List<Handler> handlers;

    @Deprecated
    private final WebExecutorStats executorStats;

    private final WebExecutorThreadPoolStats webExecutorThreadPoolStats;

    private final WebExecutorThreadPool webServiceExecutor;

    private final ServerConnector httpConnector;

    private final ServerConnector httpsConnector;

    private final FilterInitializer filterInitializer;

    private JettyStatisticsCollector jettyStatisticsCollector;

    private PulsarSslFactory sslFactory;

    private ScheduledFuture<?> sslContextRefreshTask;

    @Getter
    private static final DynamicSkipUnknownPropertyHandler sharedUnknownPropertyHandler = new DynamicSkipUnknownPropertyHandler();

    public void updateHttpRequestsFailOnUnknownPropertiesEnabled(boolean httpRequestsFailOnUnknownPropertiesEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public WebService(PulsarService pulsar) throws PulsarServerException {
        this.handlers = new ArrayList<>();
        this.pulsar = pulsar;
        ServiceConfiguration config = pulsar.getConfiguration();
        this.webServiceExecutor = new WebExecutorThreadPool(config.getNumHttpServerThreads(), "pulsar-web", config.getHttpServerThreadPoolQueueSize());
        this.executorStats = WebExecutorStats.getStats(webServiceExecutor);
        this.webExecutorThreadPoolStats = new WebExecutorThreadPoolStats(pulsar.getOpenTelemetry().getMeter(), webServiceExecutor);
        this.server = new Server(webServiceExecutor);
        if (config.getMaxHttpServerConnections() > 0) {
            server.addBean(new NetworkConnectionLimit(config.getMaxHttpServerConnections(), server));
        }
        server.setStopTimeout(config.getBrokerShutdownTimeoutMs());
        List<ServerConnector> connectors = new ArrayList<>();
        Optional<Integer> port = config.getWebServicePort();
        HttpConfiguration httpConfig = new HttpConfiguration();
        httpConfig.setUriCompliance(UriCompliance.LEGACY);
        if (config.isWebServiceTrustXForwardedFor()) {
            httpConfig.addCustomizer(new ForwardedRequestCustomizer());
        }
        httpConfig.setRequestHeaderSize(pulsar.getConfig().getHttpMaxRequestHeaderSize());
        httpConfig.setIdleTimeout(pulsar.getConfig().getHttpServerIdleTimeout());
        HttpConnectionFactory httpConnectionFactory = new HttpConnectionFactory(httpConfig);
        if (port.isPresent()) {
            List<ConnectionFactory> connectionFactories = new ArrayList<>();
            if (config.isWebServiceHaProxyProtocolEnabled()) {
                connectionFactories.add(new ProxyConnectionFactory());
            }
            connectionFactories.add(httpConnectionFactory);
            httpConnector = new ServerConnector(server, connectionFactories.toArray(new ConnectionFactory[0]));
            httpConnector.setPort(port.get());
            httpConnector.setHost(pulsar.getBindAddress());
            connectors.add(httpConnector);
        } else {
            httpConnector = null;
        }
        Optional<Integer> tlsPort = config.getWebServicePortTls();
        if (tlsPort.isPresent()) {
            try {
                PulsarSslConfiguration sslConfiguration = buildSslConfiguration(config);
                this.sslFactory = (PulsarSslFactory) Class.forName(config.getSslFactoryPlugin()).getConstructor().newInstance();
                this.sslFactory.initialize(sslConfiguration);
                this.sslFactory.createInternalSslContext();
                if (config.getTlsCertRefreshCheckDurationSec() > 0) {
                    this.sslContextRefreshTask = this.pulsar.getExecutor().scheduleWithFixedDelay(this::refreshSslContext, config.getTlsCertRefreshCheckDurationSec(), config.getTlsCertRefreshCheckDurationSec(), TimeUnit.SECONDS);
                }
                SslContextFactory.Server sslCtxFactory = JettySslContextFactory.createSslContextFactory(config.getWebServiceTlsProvider(), this.sslFactory, config.isTlsRequireTrustedClientCertOnConnect(), config.getTlsCiphers(), config.getTlsProtocols());
                List<ConnectionFactory> connectionFactories = new ArrayList<>();
                if (config.isWebServiceHaProxyProtocolEnabled()) {
                    connectionFactories.add(new ProxyConnectionFactory());
                }
                connectionFactories.add(new SslConnectionFactory(sslCtxFactory, httpConnectionFactory.getProtocol()));
                connectionFactories.add(httpConnectionFactory);
                // org.eclipse.jetty.server.AbstractConnectionFactory.getFactories contains similar logic
                // this is needed for TLS authentication
                if (httpConfig.getCustomizer(SecureRequestCustomizer.class) == null) {
                    // disable SNI host check for backwards compatibility with Jetty 9.x
                    boolean sniHostCheck = false;
                    httpConfig.addCustomizer(new SecureRequestCustomizer(sniHostCheck));
                }
                httpsConnector = new ServerConnector(server, connectionFactories.toArray(new ConnectionFactory[0]));
                httpsConnector.setPort(tlsPort.get());
                httpsConnector.setHost(pulsar.getBindAddress());
                connectors.add(httpsConnector);
            } catch (Exception e) {
                throw new PulsarServerException(e);
            }
        } else {
            httpsConnector = null;
        }
        // Limit number of concurrent HTTP connections to avoid getting out of file descriptors
        connectors.forEach(c -> {
            c.setAcceptQueueSize(config.getHttpServerAcceptQueueSize());
            c.setIdleTimeout(pulsar.getConfig().getHttpServerIdleTimeout());
        });
        server.setConnectors(connectors.toArray(new ServerConnector[connectors.size()]));
        filterInitializer = new FilterInitializer(pulsar);
        // Whether to reject requests with unknown attributes.
        sharedUnknownPropertyHandler.setSkipUnknownProperty(!config.isHttpRequestsFailOnUnknownPropertiesEnabled());
    }

    public void addRestResources(String basePath, boolean requiresAuthentication, Map<String, Object> attributeMap, boolean useSharedJsonMapperProvider, String... javaPackages) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addRestResource(String basePath, boolean requiresAuthentication, Map<String, Object> attributeMap, boolean useSharedJsonMapperProvider, Class<?>... resourceClasses) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void addResourceServlet(String basePath, boolean requiresAuthentication, Map<String, Object> attributeMap, ResourceConfig config, boolean useSharedJsonMapperProvider) {
        if (useSharedJsonMapperProvider) {
            JsonMapperProvider jsonMapperProvider = new JsonMapperProvider(sharedUnknownPropertyHandler);
            config.register(jsonMapperProvider);
            config.register(UnrecognizedPropertyExceptionMapper.class);
        } else {
            config.register(JsonMapperProvider.class);
        }
        config.register(MultiPartFeature.class);
        ServletHolder servletHolder = new ServletHolder(new ServletContainer(config));
        servletHolder.setAsyncSupported(true);
        addServlet(basePath, servletHolder, requiresAuthentication, attributeMap);
    }

    private static class FilterInitializer {

        private final List<FilterHolder> filterHolders = new ArrayList<>();

        private final FilterHolder authenticationFilterHolder;

        FilterInitializer(PulsarService pulsarService) {
            ServiceConfiguration config = pulsarService.getConfiguration();
            if (config.isHttpRequestsLimitEnabled()) {
                filterHolders.add(new FilterHolder(new RateLimitingFilter(config.getHttpRequestsMaxPerSecond(), pulsarService.getOpenTelemetry().getMeter())));
            }
            // wait until the PulsarService is ready to serve incoming requests
            filterHolders.add(new FilterHolder(new WaitUntilPulsarServiceIsReadyForIncomingRequestsFilter(pulsarService)));
            boolean brokerInterceptorEnabled = pulsarService.getBrokerInterceptor() != null;
            if (brokerInterceptorEnabled) {
                ExceptionHandler handler = new ExceptionHandler();
                // Enable PreInterceptFilter only when interceptors are enabled
                filterHolders.add(new FilterHolder(new PreInterceptFilter(pulsarService.getBrokerInterceptor(), handler)));
                // The `ProcessHandlerFilter` is used to overwrite `doFilter` method, which cannot be called multiple
                // times inside one `Filter`, so we cannot use one `ProcessHandlerFilter` with a `BrokerInterceptors` to
                // hold all interceptors, instead we need to create a `ProcessHandlerFilter` for each `interceptor`.
                if (pulsarService.getBrokerInterceptor() instanceof BrokerInterceptors) {
                    for (BrokerInterceptor interceptor : ((BrokerInterceptors) pulsarService.getBrokerInterceptor()).getInterceptors().values()) {
                        filterHolders.add(new FilterHolder(new ProcessHandlerFilter(interceptor)));
                    }
                } else {
                    filterHolders.add(new FilterHolder(new ProcessHandlerFilter(pulsarService.getBrokerInterceptor())));
                }
            }
            if (config.isAuthenticationEnabled()) {
                authenticationFilterHolder = new FilterHolder(new AuthenticationFilter(pulsarService.getBrokerService().getAuthenticationService()));
                filterHolders.add(authenticationFilterHolder);
            } else {
                authenticationFilterHolder = null;
            }
            if (config.isDisableHttpDebugMethods()) {
                filterHolders.add(new FilterHolder(new DisableDebugHttpMethodFilter(config)));
            }
            if (config.getHttpMaxRequestSize() > 0) {
                filterHolders.add(new FilterHolder(new MaxRequestSizeFilter(config.getHttpMaxRequestSize())));
            }
            if (brokerInterceptorEnabled) {
                filterHolders.add(new FilterHolder(new ResponseHandlerFilter(pulsarService)));
            }
        }

        public void addFilters(ServletContextHandler context, boolean requiresAuthentication) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        // Filter that waits until the PulsarService is ready to serve incoming requests
        private static class WaitUntilPulsarServiceIsReadyForIncomingRequestsFilter implements Filter {

            private final PulsarService pulsarService;

            public WaitUntilPulsarServiceIsReadyForIncomingRequestsFilter(PulsarService pulsarService) {
                this.pulsarService = pulsarService;
            }

            @Override
            public void init(FilterConfig filterConfig) throws ServletException {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain) throws IOException, ServletException {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void destroy() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }
    }

    public void addServlet(String path, ServletHolder servletHolder, boolean requiresAuthentication, Map<String, Object> attributeMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addWebSocketServlet(String path, JettyWebSocketServlet webSocketServlet, Map<String, Object> attributeMap) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addStaticResources(String basePath, String resourcePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void start() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void close(boolean waitUtilServerStopped) throws PulsarServerException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void doClose() throws Exception {
        server.stop();
        // unregister statistics from Prometheus client's default CollectorRegistry singleton
        // to prevent memory leaks in tests
        if (jettyStatisticsCollector != null) {
            try {
                CollectorRegistry.defaultRegistry.unregister(jettyStatisticsCollector);
            } catch (Exception e) {
                // ignore any exception happening in unregister
                // exception will be thrown for 2. instance of WebService in tests since
                // the register supports a single JettyStatisticsCollector
            }
            jettyStatisticsCollector = null;
        }
        webServiceExecutor.join();
        if (this.sslContextRefreshTask != null) {
            this.sslContextRefreshTask.cancel(true);
        }
        webExecutorThreadPoolStats.close();
        this.executorStats.close();
        log.info("Web service closed");
    }

    public Optional<Integer> getListenPortHTTP() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Optional<Integer> getListenPortHTTPS() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PulsarSslConfiguration buildSslConfiguration(ServiceConfiguration serviceConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void refreshSslContext() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final Logger log = LoggerFactory.getLogger(WebService.class);
}
