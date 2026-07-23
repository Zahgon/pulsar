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
package org.apache.pulsar.broker.resourcegroup;

import org.apache.pulsar.broker.qos.MonotonicClock;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.service.PublishRateLimiterImpl;
import org.apache.pulsar.broker.service.ServerCnxThrottleTracker;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.ResourceGroup;

public class ResourceGroupPublishLimiter extends PublishRateLimiterImpl {

    private volatile long publishMaxMessageRate;

    private volatile long publishMaxByteRate;

    public ResourceGroupPublishLimiter(ResourceGroup resourceGroup, MonotonicClock monotonicClock) {
        super(monotonicClock, producer -> {
            producer.getCnx().getThrottleTracker().markThrottled(ServerCnxThrottleTracker.ThrottleType.ResourceGroupPublishRate);
        }, producer -> {
            producer.getCnx().getThrottleTracker().unmarkThrottled(ServerCnxThrottleTracker.ThrottleType.ResourceGroupPublishRate);
        });
        update(resourceGroup);
    }

    @Override
    public void update(Policies policies, String clusterName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void update(PublishRate maxPublishRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void update(BytesAndMessagesCount maxPublishRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BytesAndMessagesCount getResourceGroupPublishValues() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void update(ResourceGroup resourceGroup) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void update(long publishRateInMsgs, long publishRateInBytes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
