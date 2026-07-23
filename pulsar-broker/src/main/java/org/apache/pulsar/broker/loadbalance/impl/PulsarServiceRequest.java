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
package org.apache.pulsar.broker.loadbalance.impl;

import org.apache.pulsar.broker.loadbalance.ServiceRequest;

public class PulsarServiceRequest extends ServiceRequest {

    private double msgRateIn;

    private double msgThroughputIn;

    private double msgRateOut;

    private double getMsgThroughputOut;

    private long msgBacklog;

    private long totalProducers;

    private long activeSubscribers;

    private long totalSubscribers;

    private long totalQueues;

    private long totalTopics;

    public double getMsgRateIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgRateIn(double msgRateIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgThroughputIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgThroughputIn(double msgThroughputIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgRateOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgRateOut(double msgRateOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getGetMsgThroughputOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setGetMsgThroughputOut(double getMsgThroughputOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMsgBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgBacklog(long msgBacklog) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setTotalProducers(long totalProducers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getActiveSubscribers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setActiveSubscribers(long activeSubscribers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalSubscribers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setTotalSubscribers(long totalSubscribers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalQueues() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setTotalQueues(long totalQueues) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setTotalTopics(long totalTopics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
