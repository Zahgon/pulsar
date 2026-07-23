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

/**
 * this class represents usages of resources used by a namespace, this is an aggregate of all the topics and queues on
 * the namespace. The class is designed from load balancing perspective so it only tracks resources that matter to load
 * Manager and the metrics are calculated how load manager prefers it.
 */
public class NamespaceUsage {

    /**
     * Total rate of messages produced on the broker (msg/s).
     */
    private double msgRateIn;

    /**
     * Total throughput of messages produced on the broker (byte/s).
     */
    private double msgThroughputIn;

    /**
     * Rate of persistent messages produced on the broker (msg/s).
     */
    private double msgPersistentRateIn;

    /**
     * Throughput of persistent messages produced on the broker (byte/s).
     */
    private double msgPersistentThroughputIn;

    /**
     * Rate of non-persistent messages produced on the broker (msg/s).
     */
    private double msgNonPersistentRateIn;

    /**
     * Throughput of non-persistent messages produced on the broker (byte/s).
     */
    private double msgNonPersistentThroughputIn;

    /**
     * Total rate of messages consumed from the broker (msg/s).
     */
    private double msgRateOut;

    /**
     * Total throughput of messages consumed from the broker (byte/s).
     */
    private double msgThroughputOut;

    /**
     * Number of messages in backlog for the broker.
     */
    private long msgBacklog;

    /**
     * Space used to store the messages for the broker (bytes).
     */
    private long storageSize;

    /**
     * Total number of producers = producer(queues) + producer(topics).
     */
    private long totalProducers;

    /**
     * Number of clusters the namespace is replicated on.
     */
    private long totalReplicatedClusters;

    /**
     * Total number of queues.
     */
    private long totalQueues;

    /**
     * Total number of topics.
     */
    private long totalTopics;

    private long activeSubscribers;

    private long totalSubscribers;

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

    public double getMsgPersistentRateIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgPersistentRateIn(double msgPersistentRateIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgPersistentThroughputIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgPersistentThroughputIn(double msgPersistentThroughputIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgNonPersistentRateIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgNonPersistentRateIn(double msgNonPersistentRateIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgNonPersistentThroughputIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgNonPersistentThroughputIn(double msgNonPersistentThroughputIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgRateOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgRateOut(double msgRateOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getMsgThroughputOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgThroughputOut(double msgThroughputOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMsgBacklog() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMsgBacklog(long msgBacklog) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getStorageSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setStorageSize(long storageSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalProducers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setTotalProducers(long totalProducers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getTotalReplicatedClusters() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setTotalReplicatedClusters(long totalReplicatedClusters) {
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
