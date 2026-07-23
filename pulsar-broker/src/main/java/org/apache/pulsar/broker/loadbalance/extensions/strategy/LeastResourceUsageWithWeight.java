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
package org.apache.pulsar.broker.loadbalance.extensions.strategy;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import javax.annotation.concurrent.ThreadSafe;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.extensions.LoadManagerContext;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLoadData;
import org.apache.pulsar.common.naming.ServiceUnitId;

/**
 * Placement strategy which selects a broker based on which one has the least resource usage with weight.
 * This strategy takes into account the historical load percentage and short-term load percentage, and thus will not
 * cause cluster fluctuations due to short-term load jitter.
 */
@Slf4j
@ThreadSafe
public class LeastResourceUsageWithWeight implements BrokerSelectionStrategy {

    // Maintain this list to reduce object creation.
    private final ThreadLocal<ArrayList<String>> bestBrokers;

    private final ThreadLocal<HashSet<String>> noLoadDataBrokers;

    public LeastResourceUsageWithWeight() {
        this.bestBrokers = ThreadLocal.withInitial(ArrayList::new);
        this.noLoadDataBrokers = ThreadLocal.withInitial(HashSet::new);
    }

    // A broker's max resource usage with weight using its historical load and short-term load data with weight.
    private double getMaxResourceUsageWithWeight(final String broker, final BrokerLoadData brokerLoadData, final ServiceConfiguration conf, boolean debugMode) {
        final double overloadThreshold = conf.getLoadBalancerBrokerOverloadedThresholdPercentage() / 100.0;
        final var maxUsageWithWeight = brokerLoadData.getWeightedMaxEMA();
        if (maxUsageWithWeight > overloadThreshold) {
            log.warn("Broker {} is overloaded, brokerLoad({}%) > overloadThreshold({}%). load data:{{}}", broker, maxUsageWithWeight * 100, overloadThreshold * 100, brokerLoadData.toString(conf));
        } else if (debugMode) {
            log.info("Broker {} load data:{{}}", broker, brokerLoadData.toString(conf));
        }
        return maxUsageWithWeight;
    }

    @Override
    public Optional<String> select(Set<String> candidates, ServiceUnitId bundleToAssign, LoadManagerContext context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
