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
package org.apache.pulsar.common.util;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

/**
 * Implements cancellation and timeout support for CompletableFutures.
 * <p>
 * This class ensures that the cancel action gets called once after the future completes with
 * either {@link CancellationException} or {@link TimeoutException}.
 * The implementation handles possible race conditions that
 * might happen when the future gets cancelled before the cancel action is set to this handler.
 * <p>
 * For timeouts, CompletableFuture's "orTimeout" method introduced in JDK9
 * can be used in client code.
 * <p>
 * Cancellation and timeout support will only be active on the future where the
 * cancellation handler has been attached to. Cancellation won't happen if .cancel is called on
 * any "downstream" dependent futures. A cancellation or timeout that happens in any "upstream"
 * future will get handled.
 */
public class CompletableFutureCancellationHandler {

    private enum CompletionStatus {

        PENDING, CANCELLED, DONE
    }

    private volatile CompletionStatus completionStatus = CompletionStatus.PENDING;

    private volatile Runnable cancelAction;

    private final AtomicBoolean cancelHandled = new AtomicBoolean();

    private boolean attached;

    public <T> CompletableFuture<T> createFuture() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized void attachToFuture(CompletableFuture<?> future) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setCancelAction(Runnable cancelAction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private BiConsumer<Object, ? super Throwable> whenCompleteFunction() {
        return (v, throwable) -> {
            if (throwable instanceof CancellationException || throwable instanceof TimeoutException) {
                completionStatus = CompletionStatus.CANCELLED;
            } else {
                completionStatus = CompletionStatus.DONE;
            }
            runCancelActionOnceIfCancelled();
        };
    }

    private void runCancelActionOnceIfCancelled() {
        if (completionStatus != CompletionStatus.PENDING && cancelAction != null && cancelHandled.compareAndSet(false, true)) {
            if (completionStatus == CompletionStatus.CANCELLED) {
                cancelAction.run();
            }
            // clear cancel action reference when future completes
            cancelAction = null;
        }
    }
}
