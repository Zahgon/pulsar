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

import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import lombok.experimental.UtilityClass;

/**
 * Utility class for managing Netty LenghtFieldBasedFrameDecoder instances in a Netty ChannelPipeline
 * for the Pulsar binary protocol.
 */
@UtilityClass
public class FrameDecoderUtil {

    public static final String FRAME_DECODER_HANDLER = "frameDecoder";

    public static void addFrameDecoder(ChannelPipeline pipeline, int maxMessageSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void replaceFrameDecoder(ChannelPipeline pipeline, int maxMessageSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void removeFrameDecoder(ChannelPipeline pipeline) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static LengthFieldBasedFrameDecoder createFrameDecoder(int maxMessageSize) {
        return new LengthFieldBasedFrameDecoder(maxMessageSize + Commands.MESSAGE_SIZE_FRAME_PADDING, 0, 4, 0, 4);
    }
}
