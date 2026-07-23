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
package org.apache.pulsar.client.admin.internal;

import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.ws.rs.ClientErrorException;
import javax.ws.rs.ServerErrorException;
import javax.ws.rs.ServiceUnavailableException;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.client.Entity;
import javax.ws.rs.client.Invocation.Builder;
import javax.ws.rs.client.InvocationCallback;
import javax.ws.rs.client.WebTarget;
import javax.ws.rs.core.GenericType;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.PulsarAdminException.ConflictException;
import org.apache.pulsar.client.admin.PulsarAdminException.ConnectException;
import org.apache.pulsar.client.admin.PulsarAdminException.GettingAuthenticationDataException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotAllowedException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotAuthorizedException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException;
import org.apache.pulsar.client.admin.PulsarAdminException.PreconditionFailedException;
import org.apache.pulsar.client.admin.PulsarAdminException.ServerSideErrorException;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.policies.data.ErrorData;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Abstract base class for all admin resources.
 */
public abstract class BaseResource {

    private static final Logger log = LoggerFactory.getLogger(BaseResource.class);

    protected final Authentication auth;

    protected final long requestTimeoutMs;

    protected BaseResource(Authentication auth, long requestTimeoutMs) {
        this.auth = auth;
        this.requestTimeoutMs = requestTimeoutMs;
    }

    public Builder request(final WebTarget target) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // do the authentication stage, and once authentication completed return a Builder
    public CompletableFuture<Builder> requestAsync(final WebTarget target) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> CompletableFuture<Void> asyncPutRequest(final WebTarget target, Entity<T> entity) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T, R> void asyncPostRequestWithResponse(final WebTarget target, Entity<T> entity, InvocationCallback<R> callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> CompletableFuture<Void> asyncPostRequest(final WebTarget target, Entity<T> entity) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> void asyncGetRequest(final WebTarget target, InvocationCallback<T> callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> CompletableFuture<T> asyncGetRequest(final WebTarget target, FutureCallback<T> callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected <T> CompletableFuture<T> asyncGetRequest(final WebTarget target, Class<? extends T> type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected <T> CompletableFuture<T> asyncGetRequest(final WebTarget target, GenericType<T> type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private <T> CompletableFuture<T> asyncGetRequest(final WebTarget target, Function<Response, T> readResponse) {
        final CompletableFuture<T> future = new CompletableFuture<>();
        asyncGetRequest(target, new InvocationCallback<Response>() {

            @Override
            public void completed(Response response) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void failed(Throwable throwable) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
        return future;
    }

    public CompletableFuture<Void> asyncDeleteRequest(final WebTarget target) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public <T> void asyncDeleteRequest(final WebTarget target, InvocationCallback<T> callback) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static PulsarAdminException getApiException(Throwable e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarAdminException getApiException(Response response) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getReasonFromServer(WebApplicationException e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected <T> T sync(Supplier<CompletableFuture<T>> executor) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * InvocationCallback that creates a CompletableFuture and completes it based on the response.
     * Must be subclassed to provide runtime type information to the ReST client library.
     * @param <T> type to which the response body is parsed in case of success
     */
    abstract static class FutureCallback<T> implements InvocationCallback<T> {

        private final CompletableFuture<T> future = new CompletableFuture<>();

        @Override
        public void completed(T value) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void failed(Throwable throwable) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public CompletableFuture<T> future() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
