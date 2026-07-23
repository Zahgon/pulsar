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
package org.apache.pulsar.metadata.coordination.impl;

import java.util.EnumSet;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import org.apache.pulsar.metadata.api.MetadataStoreException.LockBusyException;
import org.apache.pulsar.metadata.api.coordination.ResourceLock;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;

@Slf4j
public class ResourceLockImpl<T> implements ResourceLock<T> {

    private final MetadataStoreExtended store;

    private final MetadataSerde<T> serde;

    private final String path;

    private volatile T value;

    private long version;

    private final CompletableFuture<Void> expiredFuture;

    private boolean revalidateAfterReconnection = false;

    private final Backoff backoff;

    private final FutureUtil.Sequencer<Void> sequencer;

    private final ScheduledExecutorService executor;

    private ScheduledFuture<?> revalidateTask;

    private enum State {

        Init, Valid, Releasing, Released
    }

    private State state;

    ResourceLockImpl(MetadataStoreExtended store, MetadataSerde<T> serde, String path, ScheduledExecutorService executor) {
        this.store = store;
        this.serde = serde;
        this.path = path;
        this.version = -1;
        this.expiredFuture = new CompletableFuture<>();
        this.sequencer = FutureUtil.Sequencer.create();
        this.state = State.Init;
        this.executor = executor;
        this.backoff = Backoff.create();
    }

    @Override
    public synchronized T getValue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized CompletableFuture<Void> updateValue(T newValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized CompletableFuture<Void> release() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> getLockExpiredFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getPath() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized CompletableFuture<Void> acquire(T newValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Simple operation of acquiring the lock with no retries, or checking for the lock content
    private CompletableFuture<Void> acquireWithNoRevalidation(T newValue) {
        if (log.isDebugEnabled()) {
            log.debug("acquireWithNoRevalidation,newValue={},version={}", newValue, version);
        }
        byte[] payload;
        try {
            payload = serde.serialize(path, newValue);
        } catch (Throwable t) {
            return FutureUtils.exception(t);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        store.put(path, payload, Optional.of(version), EnumSet.of(CreateOption.Ephemeral)).thenAccept(stat -> {
            synchronized (ResourceLockImpl.this) {
                state = State.Valid;
                version = stat.getVersion();
                value = newValue;
            }
            log.info("Acquired resource lock on {}", path);
            result.complete(null);
        }).exceptionally(ex -> {
            if (ex.getCause() instanceof BadVersionException) {
                result.completeExceptionally(new LockBusyException("Resource at " + path + " is already locked"));
            } else {
                result.completeExceptionally(ex.getCause());
            }
            return null;
        });
        return result;
    }

    synchronized void lockWasInvalidated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized CompletableFuture<Void> revalidateIfNeededAfterReconnection() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    synchronized CompletableFuture<Void> silentRevalidateOnce() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private synchronized CompletableFuture<Void> revalidate(T newValue) {
        // Since the distributed lock has been expired, we don't need to revalidate it.
        if (state != State.Valid && state != State.Init) {
            return CompletableFuture.failedFuture(new IllegalStateException("Lock was not in valid state: " + state));
        }
        if (log.isDebugEnabled()) {
            log.debug("doRevalidate with newValue={}, version={}", newValue, version);
        }
        return store.get(path).thenCompose(optGetResult -> {
            if (!optGetResult.isPresent()) {
                // The lock just disappeared, try to acquire it again
                // Reset the expectation on the version
                setVersion(-1L);
                return acquireWithNoRevalidation(newValue).thenRun(() -> log.info("Successfully re-acquired missing lock at {}", path));
            }
            GetResult res = optGetResult.get();
            if (!res.getStat().isEphemeral()) {
                return FutureUtils.exception(new LockBusyException("Path " + path + " is already created as non-ephemeral"));
            }
            T existingValue;
            try {
                existingValue = serde.deserialize(path, res.getValue(), res.getStat());
            } catch (Throwable t) {
                return FutureUtils.exception(t);
            }
            synchronized (ResourceLockImpl.this) {
                if (newValue.equals(existingValue)) {
                    // The lock value is still the same, that means that we're the
                    // logical "owners" of the lock.
                    if (res.getStat().isCreatedBySelf()) {
                        // If the new lock belongs to the same session, there's no
                        // need to recreate it.
                        version = res.getStat().getVersion();
                        value = newValue;
                        return CompletableFuture.completedFuture(null);
                    } else {
                        // The lock needs to get recreated since it belong to an earlier
                        // session which maybe expiring soon
                        log.info("Deleting stale lock at {}", path);
                        return store.delete(path, Optional.of(res.getStat().getVersion())).thenRun(() -> setVersion(-1L)).thenCompose(__ -> acquireWithNoRevalidation(newValue)).thenRun(() -> log.info("Successfully re-acquired stale lock at {}", path));
                    }
                }
                // At this point we have an existing lock with a value different to what we
                // expect. If our session is the owner, we can recreate, otherwise the
                // lock has been acquired by someone else and we give up.
                if (!res.getStat().isCreatedBySelf()) {
                    return FutureUtils.exception(new LockBusyException("Resource at " + path + " is already locked"));
                }
                return store.delete(path, Optional.of(res.getStat().getVersion())).thenRun(() -> setVersion(-1L)).thenCompose(__ -> acquireWithNoRevalidation(newValue)).thenRun(() -> log.info("Successfully re-acquired lock at {}", path));
            }
        });
    }

    private synchronized void setVersion(long version) {
        this.version = version;
    }
}
