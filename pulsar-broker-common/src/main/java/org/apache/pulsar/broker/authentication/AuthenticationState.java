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
import java.util.concurrent.CompletableFuture;
import javax.naming.AuthenticationException;
import javax.net.ssl.SSLSession;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * Interface for authentication state.
 * <p>
 * Pulsar integrates with this class in the following order:
 * 1. Initialize the class by calling {@link AuthenticationProvider#newAuthState(AuthData, SocketAddress, SSLSession)}
 * 2. Call {@link #authenticate(AuthData)}. If result is not null, send to client. And call
 *    {@link #authenticate(AuthData)} with the client's response. Repeat until result of {@link #authenticate(AuthData)}
 *    is null or an exception.
 * 3. Call {@link #getAuthRole()} and {@link #getAuthDataSource()} to use for authentication. It is expected that these
 *    responses update with each call to {@link #authenticate(AuthData)}.
 * 4. Poll {@link #isExpired()} until it returns true.
 * 5. Call {@link #refreshAuthentication()} and GoTo step 2 when client responds.
 */
public interface AuthenticationState {

    /**
     * After the authentication between client and broker completed,
     * get authentication role represent for the client.
     * It should throw exception if auth not complete.
     */
    String getAuthRole() throws AuthenticationException;

    /**
     * Challenge passed in auth data and get response data.
     * @deprecated use and implement {@link AuthenticationState#authenticateAsync(AuthData)} instead.
     */
    @Deprecated
    AuthData authenticate(AuthData authData) throws AuthenticationException;

    default CompletableFuture<AuthData> authenticateAsync(AuthData authData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Return AuthenticationDataSource.
     */
    AuthenticationDataSource getAuthDataSource();

    /**
     * Whether the authentication is completed or not.
     * @deprecated this method's logic is captured by the result of
     * {@link AuthenticationState#authenticateAsync(AuthData)}. When the result is a {@link CompletableFuture} with a
     * null result, authentication is complete. When the result is a {@link CompletableFuture} with a nonnull result,
     * authentication is incomplete and requires an auth challenge.
     */
    @Deprecated
    boolean isComplete();

    default long getStateId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default boolean isExpired() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default AuthData refreshAuthentication() throws AuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
