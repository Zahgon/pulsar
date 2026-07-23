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
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class AuthenticationDataSubscription implements AuthenticationDataSource {

    private final AuthenticationDataSource authData;

    private final String subscription;

    public AuthenticationDataSubscription(AuthenticationDataSource authData, String subscription) {
        this.authData = authData;
        this.subscription = subscription;
    }

    @Override
    public boolean hasDataFromCommand() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getCommandData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasDataFromPeer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public SocketAddress getPeerAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasDataFromTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Certificate[] getTlsCertificates() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean hasDataFromHttp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getHttpAuthType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getHttpHeader(String name) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AuthenticationDataSource getAuthData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean hasAuthData() {
        return authData != null;
    }
}
