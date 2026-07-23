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
package org.apache.pulsar.broker.loadbalance.extensions.models;

import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Label.Failure;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Label.Skip;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Label.Success;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.Admin;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.CoolDown;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.HitCount;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.NoBrokers;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.NoBundles;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.NoLoadData;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.OutDatedData;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.Overloaded;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.Underloaded;
import static org.apache.pulsar.broker.loadbalance.extensions.models.UnloadDecision.Reason.Unknown;
import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import lombok.Getter;
import org.apache.pulsar.common.stats.Metrics;

/**
 * Defines Unload Metrics.
 */
public class UnloadCounter {

    long unloadBrokerCount = 0;

    long unloadBundleCount = 0;

    @Getter
    @VisibleForTesting
    final Map<UnloadDecision.Label, Map<UnloadDecision.Reason, AtomicLong>> breakdownCounters;

    @Getter
    @VisibleForTesting
    double loadAvg;

    @Getter
    @VisibleForTesting
    double loadStd;

    private volatile long updatedAt = 0;

    public UnloadCounter() {
        breakdownCounters = Map.of(Success, Map.of(Overloaded, new AtomicLong(), Underloaded, new AtomicLong(), Admin, new AtomicLong()), Skip, Map.of(HitCount, new AtomicLong(), NoBundles, new AtomicLong(), CoolDown, new AtomicLong(), OutDatedData, new AtomicLong(), NoLoadData, new AtomicLong(), NoBrokers, new AtomicLong(), Unknown, new AtomicLong()), Failure, Map.of(Unknown, new AtomicLong()));
    }

    public void update(UnloadDecision decision) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void update(UnloadDecision.Label label, UnloadDecision.Reason reason) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateLoadData(double loadAvg, double loadStd) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void updateUnloadBrokerCount(int unloadBrokerCount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Metrics> toMetrics(String advertisedBrokerAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long updatedAt() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
