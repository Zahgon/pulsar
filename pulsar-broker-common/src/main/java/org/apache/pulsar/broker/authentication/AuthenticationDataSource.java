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
package org.apache.pulsar.broker.authentication;

import java.net.SocketAddress;
import java.security.cert.Certificate;
import javax.naming.AuthenticationException;
import org.apache.pulsar.common.api.AuthData;

/**
 * Interface for accessing data which are used in variety of authentication schemes on server side.
 */
public interface AuthenticationDataSource {

    /*
     * TLS
     */
    default boolean hasDataFromTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Certificate[] getTlsCertificates() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /*
     * HTTP
     */
    default boolean hasDataFromHttp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default String getHttpAuthType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default String getHttpHeader(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /*
     * Command
     */
    default boolean hasDataFromCommand() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default String getCommandData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Evaluate and challenge the data that passed in, and return processed data back.
     * It is used for mutual authentication like SASL.
     * NOTE: this method is not called by the Pulsar authentication framework.
     * @deprecated use {@link AuthenticationProvider} or {@link AuthenticationState}.
     */
    @Deprecated
    default AuthData authenticate(AuthData data) throws AuthenticationException {
        throw new AuthenticationException("Not supported");
    }

    /*
     * Peer
     */
    default boolean hasDataFromPeer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default SocketAddress getPeerAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default boolean hasSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default String getSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default void setSubscription(String subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
