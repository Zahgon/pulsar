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
package org.apache.pulsar.policies.data.loadbalancer;

import java.util.Map;

/**
 * {@link BrokerUsage} object encapsulates the resources that are only used by broker, for now, it's connections both to
 * outside JVM and to the local.
 */
public class BrokerUsage {

    private long connectionCount;

    private long replicationConnectionCount;

    public long getConnectionCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getReplicationConnectionCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setConnectionCount(long connectionCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setReplicationConnectionCount(long replicationConnectionCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static BrokerUsage populateFrom(Map<String, Object> metrics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
