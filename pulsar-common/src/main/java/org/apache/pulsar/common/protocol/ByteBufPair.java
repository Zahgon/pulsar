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
package org.apache.pulsar.common.protocol;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler.Sharable;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.util.AbstractReferenceCounted;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.ReferenceCounted;

/**
 * ByteBuf holder that contains 2 buffers.
 */
public final class ByteBufPair extends AbstractReferenceCounted {

    private ByteBuf b1;

    private ByteBuf b2;

    private final Handle<ByteBufPair> recyclerHandle;

    private static final Recycler<ByteBufPair> RECYCLER = new Recycler<ByteBufPair>() {

        @Override
        protected ByteBufPair newObject(Recycler.Handle<ByteBufPair> handle) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private ByteBufPair(Handle<ByteBufPair> recyclerHandle) {
        this.recyclerHandle = recyclerHandle;
    }

    public static ByteBufPair get(ByteBuf b1, ByteBuf b2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ByteBuf getFirst() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ByteBuf getSecond() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int readableBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public static ByteBuf coalesce(ByteBufPair pair) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void deallocate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ReferenceCounted touch(Object hint) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Encoder that writes a {@link ByteBufPair} to the socket.
     * Use {@link #getEncoder(boolean)} to get the appropriate encoder instead of referencing this.
     */
    @Deprecated
    public static final Encoder ENCODER = new Encoder();

    private static final boolean COPY_ENCODER_REQUIRED_FOR_TLS;

    static {
        boolean copyEncoderRequiredForTls = false;
        try {
            // io.netty.handler.ssl.SslHandlerCoalescingBufferQueue is only available in netty 4.1.111 and later
            // when the class is available, there's no need to use the CopyingEncoder when TLS is enabled
            ByteBuf.class.getClassLoader().loadClass("io.netty.handler.ssl.SslHandlerCoalescingBufferQueue");
        } catch (ClassNotFoundException e) {
            copyEncoderRequiredForTls = true;
        }
        COPY_ENCODER_REQUIRED_FOR_TLS = copyEncoderRequiredForTls;
    }

    /**
     * Encoder that makes a copy of the ByteBufs before writing them to the socket.
     * This is needed with Netty <4.1.111.Final when TLS is enabled, because the SslHandler will modify the input
     * ByteBufs.
     * Use {@link #getEncoder(boolean)} to get the appropriate encoder instead of referencing this.
     */
    @Deprecated
    public static final CopyingEncoder COPYING_ENCODER = new CopyingEncoder();

    public static ChannelOutboundHandlerAdapter getEncoder(boolean tlsEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Sharable
    @SuppressWarnings("checkstyle:JavadocType")
    public static class Encoder extends ChannelOutboundHandlerAdapter {

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Sharable
    @SuppressWarnings("checkstyle:JavadocType")
    public static class CopyingEncoder extends ChannelOutboundHandlerAdapter {

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
