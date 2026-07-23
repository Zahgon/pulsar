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
package org.apache.pulsar.functions.instance.state;

import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.functions.api.StateStoreContext;
import org.apache.pulsar.functions.api.state.StateValue;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;

public class PulsarMetadataStateStoreImpl implements DefaultStateStore {

    private final MetadataStore store;

    private final String prefixPath;

    private final MetadataCache<Long> countersCache;

    private final String namespace;

    private final String tenant;

    private final String name;

    private final String fqsn;

    PulsarMetadataStateStoreImpl(MetadataStore store, String prefix, String tenant, String namespace, String name) {
        this.store = store;
        this.tenant = tenant;
        this.namespace = namespace;
        this.name = name;
        this.fqsn = tenant + '/' + namespace + '/' + name;
        this.prefixPath = prefix + '/' + fqsn + '/';
        this.countersCache = store.getMetadataCache(Long.class);
    }

    @Override
    public String tenant() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String namespace() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String name() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String fqsn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void init(StateStoreContext ctx) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void put(String key, ByteBuffer value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> putAsync(String key, ByteBuffer value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void delete(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ByteBuffer get(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<ByteBuffer> getAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public StateValue getStateValue(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<StateValue> getStateValueAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrCounter(String key, long amount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> incrCounterAsync(String key, long amount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCounter(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Long> getCounterAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String getPath(String key) {
        return prefixPath + key;
    }
}
