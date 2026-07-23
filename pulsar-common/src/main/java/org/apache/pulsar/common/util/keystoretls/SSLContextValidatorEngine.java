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
package org.apache.pulsar.common.util.keystoretls;

import static javax.net.ssl.SSLEngineResult.HandshakeStatus.FINISHED;
import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import lombok.extern.slf4j.Slf4j;

/**
 * SSLContextValidatorEngine to validate 2 SSlContext.
 */
@Slf4j
public class SSLContextValidatorEngine {

    @FunctionalInterface
    public interface SSLEngineProvider {

        SSLEngine createSSLEngine(String peerHost, int peerPort);
    }

    private static final ByteBuffer EMPTY_BUF = ByteBuffer.allocate(0);

    private final SSLEngine sslEngine;

    private SSLEngineResult handshakeResult;

    private ByteBuffer appBuffer;

    private ByteBuffer netBuffer;

    private boolean finished = false;

    public static void validate(SSLEngineProvider clientSslEngineSupplier, SSLEngineProvider serverSslEngineSupplier) throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private SSLContextValidatorEngine(SSLEngineProvider sslEngineSupplier) {
        this.sslEngine = sslEngineSupplier.createSSLEngine("localhost", 0);
        appBuffer = ByteBuffer.allocate(sslEngine.getSession().getApplicationBufferSize());
        netBuffer = ByteBuffer.allocate(sslEngine.getSession().getPacketBufferSize());
    }

    void beginHandshake() throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void handshake(SSLContextValidatorEngine peerEngine) throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    boolean complete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ByteBuffer ensureCapacity(ByteBuffer existingBuffer, int newLength) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
