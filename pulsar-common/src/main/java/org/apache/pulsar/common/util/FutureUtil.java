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

import com.google.common.util.concurrent.MoreExecutors;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.concurrent.ThreadSafe;
import org.jspecify.annotations.NonNull;

/**
 * This class is aimed at simplifying work with {@code CompletableFuture}.
 */
public class FutureUtil {

    public static CompletableFuture<Void> waitForAll(Collection<? extends CompletableFuture<?>> futures) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Void> runWithCurrentThread(Runnable runnable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> CompletableFuture<List<T>> waitForAll(Stream<CompletableFuture<List<T>>> futures) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> void completeAfter(final CompletableFuture<T> dest, CompletableFuture<T> src) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void completeAfterAll(final CompletableFuture<Void> dest, CompletableFuture<? extends Object>... src) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Object> waitForAny(Collection<? extends CompletableFuture<?>> futures) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Optional<Object>> waitForAny(Collection<? extends CompletableFuture<?>> futures, Predicate<Object> tester) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Void> waitForAllAndSupportCancel(Collection<? extends CompletableFuture<?>> futures) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void whenCancelledOrTimedOut(CompletableFuture<?> future, Runnable cancelAction) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> CompletableFuture<T> failedFuture(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Throwable unwrapCompletionException(Throwable ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @ThreadSafe
    public static class Sequencer<T> {

        private CompletableFuture<T> sequencerFuture = CompletableFuture.completedFuture(null);

        private final boolean allowExceptionBreakChain;

        public Sequencer(boolean allowExceptionBreakChain) {
            this.allowExceptionBreakChain = allowExceptionBreakChain;
        }

        public static <T> Sequencer<T> create(boolean allowExceptionBreakChain) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public static <T> Sequencer<T> create() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public synchronized CompletableFuture<T> sequential(Supplier<CompletableFuture<T>> newTask) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> CompletableFuture<T> createFutureWithTimeout(Duration timeout, ScheduledExecutorService executor, Supplier<Throwable> exceptionSupplier) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> CompletableFuture<T> addTimeoutHandling(CompletableFuture<T> future, Duration timeout, ScheduledExecutorService executor, Supplier<Throwable> exceptionSupplier) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T> CompletableFuture<T> composeAsync(Supplier<CompletableFuture<T>> futureSupplier, Executor executor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TimeoutException createTimeoutException(String message, Class<?> sourceClass, String sourceMethod) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class LowOverheadTimeoutException extends TimeoutException {

        private static final long serialVersionUID = 1L;

        LowOverheadTimeoutException(String message, Class<?> sourceClass, String sourceMethod) {
            super(message);
            setStackTrace(new StackTraceElement[] { new StackTraceElement(sourceClass.getName(), sourceMethod, null, -1) });
        }

        @Override
        public synchronized Throwable fillInStackTrace() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Optional<Throwable> getException(CompletableFuture<T> future) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletionException wrapToCompletionException(Throwable throwable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Executes an operation using the supplied {@link Executor}
     * and notify failures on the supplied {@link CompletableFuture}.
     *
     * @param runnable the runnable to execute
     * @param executor  the executor to use for executing the runnable
     * @param completableFuture  the future to complete in case of exceptions
     * @return
     */
    public static void safeRunAsync(Runnable runnable, Executor executor, CompletableFuture completableFuture) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> T getAndCleanupOnInterrupt(CompletableFuture<T> future, Consumer<T> cleanupAction) throws InterruptedException, ExecutionException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
