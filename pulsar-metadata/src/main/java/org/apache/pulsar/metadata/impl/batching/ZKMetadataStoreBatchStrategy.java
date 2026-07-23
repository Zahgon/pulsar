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
package org.apache.pulsar.metadata.impl.batching;

import java.util.ArrayList;
import java.util.List;
import org.apache.pulsar.metadata.api.MetadataNodeSizeStats;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.client.ZKClientConfig;
import org.apache.zookeeper.common.ZKConfig;
import org.jctools.queues.MessagePassingQueue;

public class ZKMetadataStoreBatchStrategy implements MetadataStoreBatchStrategy {

    // The headers of response command contains the following attributes, which cost 88 bytes.
    // Base attrs: xid(int), zxid(long), err(int), len(int)
    // Stat attrs: czxid(long), mzxid(long), ctime(long), mtime(long), version(int), cversion(int), aversion(int)
    //             ephemeralOwner(long), dataLength(int), numChildren(int), pzxid(long)
    // By the way, the length of response header may be different between different version, since we had use a half
    // of max size, we can skip to consider the difference.
    public static final int ZK_RESPONSE_HEADER_LEN = 88;

    private final int defaultSize;

    private final int maxOperations;

    private final int maxGetSize;

    private final int maxPutSize;

    private final MetadataNodeSizeStats nodeSizeStats;

    public ZKMetadataStoreBatchStrategy(MetadataNodeSizeStats nodeSizeStats, int maxOperations, int defaultMaxSize, ZooKeeper zkc) {
        int maxSizeConfigured = zkc.getClientConfig().getInt(ZKConfig.JUTE_MAXBUFFER, ZKClientConfig.CLIENT_MAX_PACKET_LENGTH_DEFAULT);
        maxSizeConfigured = maxSizeConfigured > 0 ? maxSizeConfigured : defaultMaxSize;
        this.maxOperations = maxOperations;
        this.maxGetSize = maxSizeConfigured;
        this.maxPutSize = maxSizeConfigured;
        this.nodeSizeStats = nodeSizeStats;
        // If the size of the node can not be calculated by "nodeSizeStats", at most package 8 ops into a batch.
        this.defaultSize = Math.max(maxPutSize >>> 4, 1024);
    }

    public int maxSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<MetadataOp> nextBatch(MessagePassingQueue<MetadataOp> opsSrc) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
