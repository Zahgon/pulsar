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
import com.google.common.base.Strings;
import io.netty.resolver.AddressResolver;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lombok.Data;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AutoClusterFailoverBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.ServiceUrlProvider;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;

/**
 * A service URL provider that automatically fails over from the primary Pulsar service URL to one of
 * the secondary service URLs and switches back after the primary service recovers.
 *
 * <p>Each instance is tied to the lifecycle of one {@link PulsarClient}. Once initialized by a
 * Pulsar client, it must not be reused by another client. Create a new provider instance for each
 * Pulsar client.
 */
@Slf4j
@Data
public class AutoClusterFailover implements ServiceUrlProvider {

    private PulsarClientImpl pulsarClient;

    private volatile String currentPulsarServiceUrl;

    private final String primary;

    private final List<String> secondary;

    private final AutoClusterFailoverBuilder.FailoverPolicy failoverPolicy;

    private Authentication primaryAuthentication;

    private final Map<String, Authentication> secondaryAuthentications;

    private String primaryTlsTrustCertsFilePath;

    private final Map<String, String> secondaryTlsTrustCertsFilePaths;

    private String primaryTlsTrustStorePath;

    private Map<String, String> secondaryTlsTrustStorePaths;

    private String primaryTlsTrustStorePassword;

    private Map<String, String> secondaryTlsTrustStorePasswords;

    private final long failoverDelayNs;

    private final long switchBackDelayNs;

    private final ScheduledExecutorService executor;

    private volatile long recoverTimestamp;

    private volatile long failedTimestamp;

    private final long intervalMs;

    private static final int TIMEOUT = 30_000;

    private final PulsarServiceNameResolver resolver;

    private AddressResolver<InetSocketAddress> addressResolver;

    private AutoClusterFailover(AutoClusterFailoverBuilderImpl builder) {
        this.primary = builder.primary;
        this.secondary = builder.secondary;
        this.failoverPolicy = builder.failoverPolicy;
        this.secondaryAuthentications = builder.secondaryAuthentications;
        this.secondaryTlsTrustCertsFilePaths = builder.secondaryTlsTrustCertsFilePaths;
        this.secondaryTlsTrustStorePaths = builder.secondaryTlsTrustStorePaths;
        this.secondaryTlsTrustStorePasswords = builder.secondaryTlsTrustStorePasswords;
        this.failoverDelayNs = builder.failoverDelayNs;
        this.switchBackDelayNs = builder.switchBackDelayNs;
        this.currentPulsarServiceUrl = builder.primary;
        this.recoverTimestamp = -1;
        this.failedTimestamp = -1;
        this.intervalMs = builder.checkIntervalMs;
        this.resolver = new PulsarServiceNameResolver();
        this.executor = Executors.newSingleThreadScheduledExecutor(new ExecutorProvider.ExtendedThreadFactory("pulsar-service-provider"));
    }

    @Override
    public synchronized void initialize(PulsarClient client) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean probeAvailable(String url) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static long nanosToMillis(long nanos) {
        return Math.max(0L, Math.round(nanos / 1_000_000.0d));
    }

    private void updateServiceUrl(String target, Authentication authentication, String tlsTrustCertsFilePath, String tlsTrustStorePath, String tlsTrustStorePassword) {
        try {
            if (!Strings.isNullOrEmpty(tlsTrustCertsFilePath)) {
                pulsarClient.updateTlsTrustCertsFilePath(tlsTrustCertsFilePath);
            }
            if (authentication != null) {
                pulsarClient.updateAuthentication(authentication);
            }
            if (!Strings.isNullOrEmpty(tlsTrustStorePath)) {
                pulsarClient.updateTlsTrustStorePathAndPassword(tlsTrustStorePath, tlsTrustStorePassword);
            }
            pulsarClient.updateServiceUrl(target);
            pulsarClient.reloadLookUp();
            currentPulsarServiceUrl = target;
        } catch (IOException e) {
            log.error("Current Pulsar service is {}, " + "failed to switch back to {} ", currentPulsarServiceUrl, target, e);
        }
    }

    private void probeAndUpdateServiceUrl(List<String> targetServiceUrls, Map<String, Authentication> authentications, Map<String, String> tlsTrustCertsFilePaths, Map<String, String> tlsTrustStorePaths, Map<String, String> tlsTrustStorePasswords) {
        if (probeAvailable(currentPulsarServiceUrl)) {
            failedTimestamp = -1;
            return;
        }
        long currentTimestamp = System.nanoTime();
        if (failedTimestamp == -1) {
            failedTimestamp = currentTimestamp;
        } else if (currentTimestamp - failedTimestamp >= failoverDelayNs) {
            for (String targetServiceUrl : targetServiceUrls) {
                if (probeAvailable(targetServiceUrl)) {
                    log.info("Current Pulsar service is {}, it has been down for {} ms, " + "switch to the service {}. The current service down at {}", currentPulsarServiceUrl, nanosToMillis(currentTimestamp - failedTimestamp), targetServiceUrl, failedTimestamp);
                    updateServiceUrl(targetServiceUrl, authentications != null ? authentications.get(targetServiceUrl) : null, tlsTrustCertsFilePaths != null ? tlsTrustCertsFilePaths.get(targetServiceUrl) : null, tlsTrustStorePaths != null ? tlsTrustStorePaths.get(targetServiceUrl) : null, tlsTrustStorePasswords != null ? tlsTrustStorePasswords.get(targetServiceUrl) : null);
                    failedTimestamp = -1;
                    break;
                } else {
                    log.warn("Current Pulsar service is {}, it has been down for {} ms. " + "Failed to switch to service {}, " + "because it is not available, continue to probe next pulsar service.", currentPulsarServiceUrl, nanosToMillis(currentTimestamp - failedTimestamp), targetServiceUrl);
                }
            }
        }
    }

    private void probeAndUpdateServiceUrl(String targetServiceUrl, Authentication authentication, String tlsTrustCertsFilePath, String tlsTrustStorePath, String tlsTrustStorePassword) {
        if (probeAvailable(currentPulsarServiceUrl)) {
            failedTimestamp = -1;
            return;
        }
        long currentTimestamp = System.nanoTime();
        if (failedTimestamp == -1) {
            failedTimestamp = currentTimestamp;
        } else if (currentTimestamp - failedTimestamp >= failoverDelayNs) {
            if (probeAvailable(targetServiceUrl)) {
                log.info("Current Pulsar service is {}, it has been down for {} ms, " + "switch to the service {}. The current service down at {}", currentPulsarServiceUrl, nanosToMillis(currentTimestamp - failedTimestamp), targetServiceUrl, failedTimestamp);
                updateServiceUrl(targetServiceUrl, authentication, tlsTrustCertsFilePath, tlsTrustStorePath, tlsTrustStorePassword);
                failedTimestamp = -1;
            } else {
                log.error("Current Pulsar service is {}, it has been down for {} ms. " + "Failed to switch to service {}, " + "because it is not available", currentPulsarServiceUrl, nanosToMillis(currentTimestamp - failedTimestamp), targetServiceUrl);
            }
        }
    }

    private void probeAndCheckSwitchBack(String target, Authentication authentication, String tlsTrustCertsFilePath, String tlsTrustStorePath, String tlsTrustStorePassword) {
        long currentTimestamp = System.nanoTime();
        if (!probeAvailable(target)) {
            recoverTimestamp = -1;
            return;
        }
        if (recoverTimestamp == -1) {
            recoverTimestamp = currentTimestamp;
        } else if (currentTimestamp - recoverTimestamp >= switchBackDelayNs) {
            log.info("Current Pulsar service is secondary: {}, " + "the primary service: {} has been recover for {} ms, " + "switch back to the primary service", currentPulsarServiceUrl, target, nanosToMillis(currentTimestamp - recoverTimestamp));
            updateServiceUrl(target, authentication, tlsTrustCertsFilePath, tlsTrustStorePath, tlsTrustStorePassword);
            recoverTimestamp = -1;
        }
    }

    public static class AutoClusterFailoverBuilderImpl implements AutoClusterFailoverBuilder {

        private String primary;

        private List<String> secondary;

        private Map<String, Authentication> secondaryAuthentications = null;

        private Map<String, String> secondaryTlsTrustCertsFilePaths = null;

        private Map<String, String> secondaryTlsTrustStorePaths = null;

        private Map<String, String> secondaryTlsTrustStorePasswords = null;

        private FailoverPolicy failoverPolicy = FailoverPolicy.ORDER;

        private long failoverDelayNs;

        private long switchBackDelayNs;

        private long checkIntervalMs = 30_000;

        @Override
        public AutoClusterFailoverBuilder primary(@NonNull String primary) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder secondary(@NonNull List<String> secondary) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder failoverPolicy(@NonNull FailoverPolicy policy) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder secondaryAuthentication(Map<String, Authentication> authentication) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder secondaryTlsTrustCertsFilePath(Map<String, String> tlsTrustCertsFilePath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder secondaryTlsTrustStorePath(Map<String, String> tlsTrustStorePath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder secondaryTlsTrustStorePassword(Map<String, String> tlsTrustStorePassword) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder failoverDelay(long failoverDelay, TimeUnit timeUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder switchBackDelay(long switchBackDelay, TimeUnit timeUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public AutoClusterFailoverBuilder checkInterval(long interval, TimeUnit timeUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ServiceUrlProvider build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public static void checkArgument(boolean expression, @NonNull Object errorMessage) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static AutoClusterFailoverBuilder builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
