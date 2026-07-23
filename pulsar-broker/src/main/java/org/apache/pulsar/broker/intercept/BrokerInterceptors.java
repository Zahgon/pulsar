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
package org.apache.pulsar.broker.intercept;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Producer;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.intercept.InterceptException;

/**
 * A collection of broker interceptor.
 */
@Slf4j
public class BrokerInterceptors implements BrokerInterceptor {

    private final Map<String, BrokerInterceptorWithClassLoader> interceptors;

    public BrokerInterceptors(Map<String, BrokerInterceptorWithClassLoader> interceptors) {
        this.interceptors = interceptors;
    }

    public static BrokerInterceptor load(ServiceConfiguration conf) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onMessagePublish(Producer producer, ByteBuf headersAndPayload, Topic.PublishContext publishContext) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void beforeSendMessage(Subscription subscription, Entry entry, long[] ackSet, MessageMetadata msgMetadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void beforeSendMessage(Subscription subscription, Entry entry, long[] ackSet, MessageMetadata msgMetadata, Consumer consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void consumerCreated(ServerCnx cnx, Consumer consumer, Map<String, String> metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void consumerClosed(ServerCnx cnx, Consumer consumer, Map<String, String> metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void producerCreated(ServerCnx cnx, Producer producer, Map<String, String> metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void producerClosed(ServerCnx cnx, Producer producer, Map<String, String> metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void messageProduced(ServerCnx cnx, Producer producer, long startTimeNs, long ledgerId, long entryId, Topic.PublishContext publishContext) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void messageDispatched(ServerCnx cnx, Consumer consumer, long ledgerId, long entryId, ByteBuf headersAndPayload) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void messageAcked(ServerCnx cnx, Consumer consumer, CommandAck ackCmd) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void txnOpened(long tcId, String txnID) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void txnEnded(String txnID, long txnAction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onConnectionCreated(ServerCnx cnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onPulsarCommand(BaseCommand command, ServerCnx cnx) throws InterceptException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onConnectionClosed(ServerCnx cnx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onWebserviceRequest(ServletRequest request) throws IOException, ServletException, InterceptException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onWebserviceResponse(ServletRequest request, ServletResponse response) throws IOException, ServletException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initialize(PulsarService pulsarService) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean interceptorsEnabled() {
        return interceptors != null && !interceptors.isEmpty();
    }

    @VisibleForTesting
    public Map<String, BrokerInterceptorWithClassLoader> getInterceptors() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
