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

import com.google.common.collect.Lists;
import java.net.InetSocketAddress;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.pulsar.client.api.DnsResolverConfig;
import org.apache.pulsar.client.api.EventLoopGroupConfig;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.api.PulsarClientSharedResourcesBuilder;
import org.apache.pulsar.client.api.ThreadPoolConfig;
import org.apache.pulsar.client.api.TimerConfig;
import org.apache.pulsar.common.util.netty.DnsResolverUtil;

public class PulsarClientSharedResourcesBuilderImpl implements PulsarClientSharedResourcesBuilder {

    Set<PulsarClientSharedResources.SharedResource> sharedResources = new HashSet<>();

    Map<PulsarClientSharedResources.SharedResource, ResourceConfig> resourceConfigs = new HashMap<>();

    private boolean shareConfigured;

    interface ResourceConfig {
    }

    abstract static class NamedResourceConfig<T> implements ResourceConfig {

        String name;

        public T name(String name) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SuppressWarnings("unchecked")
        T self() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static class ThreadPoolResourceConfig extends NamedResourceConfig<ThreadPoolConfig> implements ThreadPoolConfig {

        int numberOfThreads = Runtime.getRuntime().availableProcessors();

        boolean daemon = Thread.currentThread().isDaemon();

        @Override
        public ThreadPoolConfig numberOfThreads(int numberOfThreads) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ThreadPoolConfig daemon(boolean daemon) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static class EventLoopResourceConfig extends NamedResourceConfig<EventLoopGroupConfig> implements EventLoopGroupConfig {

        int numberOfThreads = Runtime.getRuntime().availableProcessors();

        boolean daemon = Thread.currentThread().isDaemon();

        boolean enableBusyWait;

        EventLoopResourceConfig() {
            name = PulsarClientResourcesConfigurer.POOL_NAME_EVENT_LOOP_GROUP;
        }

        @Override
        public EventLoopGroupConfig numberOfThreads(int numberOfThreads) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public EventLoopGroupConfig daemon(boolean daemon) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public EventLoopGroupConfig enableBusyWait(boolean enableBusyWait) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static class TimerResourceConfig extends NamedResourceConfig<TimerConfig> implements TimerConfig {

        long tickDuration = 1L;

        TimeUnit tickDurationTimeUnit = TimeUnit.MILLISECONDS;

        TimerResourceConfig() {
            name = PulsarClientResourcesConfigurer.NAME_TIMER;
        }

        @Override
        public TimerConfig tickDuration(long tickDuration, TimeUnit timeUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static class DnsResolverResourceConfig implements ResourceConfig, DnsResolverConfig {

        InetSocketAddress localAddress;

        Collection<InetSocketAddress> serverAddresses;

        int minTtl = DnsResolverUtil.getDefaultMinTTL();

        int maxTtl = DnsResolverUtil.getDefaultTTL();

        int negativeTtl = DnsResolverUtil.getDefaultNegativeTTL();

        long queryTimeoutMillis = -1L;

        boolean traceEnabled = true;

        boolean tcpFallbackEnabled = true;

        boolean tcpFallbackOnTimeoutEnabled = true;

        int ndots = -1;

        Collection<String> searchDomains;

        @Override
        public DnsResolverConfig localAddress(InetSocketAddress localAddress) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig serverAddresses(Iterable<InetSocketAddress> addresses) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig minTtl(int minTtl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig maxTtl(int maxTtl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig negativeTtl(int negativeTtl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig queryTimeoutMillis(long queryTimeoutMillis) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig traceEnabled(boolean traceEnabled) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig tcpFallbackEnabled(boolean tcpFallbackEnabled) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig tcpFallbackOnTimeoutEnabled(boolean tcpFallbackOnTimeoutEnabled) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig ndots(int ndots) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public DnsResolverConfig searchDomains(Iterable<String> searchDomains) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    public PulsarClientSharedResourcesBuilder resourceTypes(PulsarClientSharedResources.SharedResource... sharedResource) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarClientSharedResourcesBuilder resourceTypes(Collection<PulsarClientSharedResources.SharedResource> sharedResource) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarClientSharedResourcesBuilder shareConfigured() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    private <T extends ResourceConfig> T getOrCreateConfig(PulsarClientSharedResources.SharedResource sharedResource) {
        return (T) resourceConfigs.computeIfAbsent(sharedResource, k -> {
            switch(sharedResource.getType()) {
                case EventLoopGroup:
                    return new EventLoopResourceConfig();
                case DnsResolver:
                    return new DnsResolverResourceConfig();
                case ThreadPool:
                    return new ThreadPoolResourceConfig();
                case Timer:
                    return new TimerResourceConfig();
                default:
                    throw new IllegalArgumentException("Unknown resource type: " + sharedResource.getType());
            }
        });
    }

    @Override
    public PulsarClientSharedResourcesBuilder configureThreadPool(PulsarClientSharedResources.SharedResource sharedResource, Consumer<ThreadPoolConfig<?>> configurer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarClientSharedResourcesBuilder configureEventLoop(Consumer<EventLoopGroupConfig> configurer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarClientSharedResourcesBuilder configureDnsResolver(Consumer<DnsResolverConfig> configurer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarClientSharedResourcesBuilder configureTimer(Consumer<TimerConfig> configurer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public PulsarClientSharedResources build() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
