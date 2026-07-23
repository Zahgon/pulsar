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
package org.apache.pulsar.client.cli;

import static org.apache.pulsar.client.internal.PulsarClientImplementationBinding.getBytes;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.HexDump;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.schema.Field;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.collections.GrowableArrayBlockingQueue;
import org.eclipse.jetty.websocket.api.Callback;
import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketClose;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketMessage;
import org.eclipse.jetty.websocket.api.annotations.OnWebSocketOpen;
import org.eclipse.jetty.websocket.api.annotations.WebSocket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * common part of consume command and read command of pulsar-client.
 */
public abstract class AbstractCmdConsume extends AbstractCmd {

    protected static final Logger LOG = LoggerFactory.getLogger(PulsarClientTool.class);

    protected static final String MESSAGE_BOUNDARY = "----- got message -----";

    protected ClientBuilder clientBuilder;

    protected Authentication authentication;

    protected String serviceURL;

    public AbstractCmdConsume() {
        // Do nothing
    }

    public void updateConfig(ClientBuilder clientBuilder, Authentication authentication, String serviceURL) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected String interpretMessage(Message<?> message, boolean displayHex, boolean printMetadata) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static String interpretByteArray(boolean displayHex, byte[] msgData) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static Map<String, Object> genericObjectToMap(GenericObject value, boolean displayHex) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static Map<String, Object> keyValueToMap(KeyValue value, boolean displayHex) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static Map<String, Object> primitiveValueToMap(Object value, boolean displayHex) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static Map<String, Object> genericRecordToMap(GenericRecord value, boolean displayHex) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @WebSocket
    public static class ConsumerSocket {

        private static final String X_PULSAR_MESSAGE_ID = "messageId";

        private final CountDownLatch closeLatch;

        private Session session;

        private CompletableFuture<Void> connected;

        final BlockingQueue<String> incomingMessages;

        public ConsumerSocket(CompletableFuture<Void> connected) {
            this.closeLatch = new CountDownLatch(1);
            this.connected = connected;
            this.incomingMessages = new GrowableArrayBlockingQueue<>();
        }

        public boolean awaitClose(int duration, TimeUnit unit) throws InterruptedException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @OnWebSocketClose
        public void onClose(int statusCode, String reason) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @OnWebSocketOpen
        public void onConnect(Session session) throws InterruptedException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @OnWebSocketMessage
        public synchronized void onMessage(String msg) throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public String receive(long timeout, TimeUnit unit) throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Session getSession() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void close() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private static final Logger log = LoggerFactory.getLogger(ConsumerSocket.class);
    }
}
