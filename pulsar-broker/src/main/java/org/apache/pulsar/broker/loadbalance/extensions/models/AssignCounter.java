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

import static org.apache.pulsar.broker.loadbalance.extensions.models.AssignCounter.Label.Failure;
import static org.apache.pulsar.broker.loadbalance.extensions.models.AssignCounter.Label.Skip;
import static org.apache.pulsar.broker.loadbalance.extensions.models.AssignCounter.Label.Success;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.pulsar.common.stats.Metrics;

/**
 * Defines Unload Metrics.
 */
public class AssignCounter {

    enum Label {

        Success, Failure, Skip
    }

    final Map<Label, AtomicLong> breakdownCounters;

    public AssignCounter() {
        breakdownCounters = Map.of(Success, new AtomicLong(), Failure, new AtomicLong(), Skip, new AtomicLong());
    }

    public void incrementSuccess() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void incrementFailure() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void incrementSkip() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Metrics> toMetrics(String advertisedBrokerAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
