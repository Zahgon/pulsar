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
package org.apache.pulsar.common.semaphore;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import lombok.experimental.UtilityClass;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter.AsyncDualMemoryLimiterPermit;

@UtilityClass
public class AsyncDualMemoryLimiterUtil {

    public static <T> CompletableFuture<T> withPermitsFuture(CompletableFuture<AsyncDualMemoryLimiterPermit> permitsFuture, Function<AsyncDualMemoryLimiterPermit, CompletableFuture<T>> function, Function<Throwable, CompletableFuture<T>> permitAcquireErrorHandler, Consumer<AsyncDualMemoryLimiterPermit> releaser) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static CompletableFuture<Void> acquireDirectMemoryPermitsAndWriteAndFlush(ChannelHandlerContext ctx, AsyncDualMemoryLimiter dualMemoryLimiter, BooleanSupplier isCancelled, BaseCommand command, Function<Throwable, CompletableFuture<Void>> permitAcquireErrorHandler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
