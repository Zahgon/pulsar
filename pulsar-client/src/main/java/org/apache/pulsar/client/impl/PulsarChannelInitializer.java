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

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.flush.FlushConsolidationHandler;
import io.netty.handler.proxy.Socks5ProxyHandler;
import io.netty.handler.ssl.SslHandler;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.FrameDecoderUtil;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.PulsarSslConfiguration;
import org.apache.pulsar.common.util.PulsarSslFactory;
import org.apache.pulsar.common.util.SecurityUtility;
import org.apache.pulsar.common.util.netty.NettyFutureUtil;

@Slf4j
public class PulsarChannelInitializer extends ChannelInitializer<SocketChannel> {

    public static final String TLS_HANDLER = "tls";

    private final Supplier<ClientCnx> clientCnxSupplier;

    @Getter
    private final boolean tlsEnabled;

    private final boolean tlsHostnameVerificationEnabled;

    private final InetSocketAddress socks5ProxyAddress;

    private final String socks5ProxyUsername;

    private final String socks5ProxyPassword;

    private final ClientConfigurationData conf;

    private final Map<String, PulsarSslFactory> pulsarSslFactoryMap;

    private static final long TLS_CERTIFICATE_CACHE_MILLIS = TimeUnit.MINUTES.toMillis(1);

    public PulsarChannelInitializer(ClientConfigurationData conf, Supplier<ClientCnx> clientCnxSupplier, ScheduledExecutorService scheduledExecutorService) throws Exception {
        super();
        this.clientCnxSupplier = clientCnxSupplier;
        this.tlsEnabled = conf.isUseTls();
        this.tlsHostnameVerificationEnabled = conf.isTlsHostnameVerificationEnable();
        this.socks5ProxyAddress = conf.getSocks5ProxyAddress();
        this.socks5ProxyUsername = conf.getSocks5ProxyUsername();
        this.socks5ProxyPassword = conf.getSocks5ProxyPassword();
        this.conf = conf.clone();
        if (tlsEnabled) {
            this.pulsarSslFactoryMap = new ConcurrentHashMap<>();
            if (scheduledExecutorService != null && conf.getAutoCertRefreshSeconds() > 0) {
                scheduledExecutorService.scheduleWithFixedDelay(() -> this.refreshSslContext(conf), conf.getAutoCertRefreshSeconds(), conf.getAutoCertRefreshSeconds(), TimeUnit.SECONDS);
            }
        } else {
            this.pulsarSslFactoryMap = null;
        }
    }

    @Override
    public void initChannel(SocketChannel ch) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Channel> initTls(Channel ch, InetSocketAddress sniHost) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Channel> initSocks5IfConfig(Channel ch) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    CompletableFuture<Channel> initializeClientCnx(Channel ch, InetSocketAddress logicalAddress, InetSocketAddress unresolvedPhysicalAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PulsarSslConfiguration buildSslConfiguration(ClientConfigurationData config, String host) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void refreshSslContext(ClientConfigurationData conf) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
