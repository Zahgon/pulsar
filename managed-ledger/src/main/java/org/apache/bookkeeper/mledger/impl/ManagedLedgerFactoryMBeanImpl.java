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
package org.apache.bookkeeper.mledger.impl;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryMXBean;
import org.apache.pulsar.common.stats.Rate;

@SuppressWarnings("checkstyle:javadoctype")
public class ManagedLedgerFactoryMBeanImpl implements ManagedLedgerFactoryMXBean {

    private final ManagedLedgerFactoryImpl factory;

    final Rate cacheHits = new Rate();

    final Rate cacheMisses = new Rate();

    final Rate cacheEvictions = new Rate();

    private final LongAdder insertedEntryCount = new LongAdder();

    private final LongAdder evictedEntryCount = new LongAdder();

    private final LongAdder cacheEntryCount = new LongAdder();

    public ManagedLedgerFactoryMBeanImpl(ManagedLedgerFactoryImpl factory) throws Exception {
        this.factory = factory;
    }

    public void refreshStats(long period, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordCacheHit(long size) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordCacheHits(int count, long totalSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordCacheMiss(int count, long totalSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordCacheEviction() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordCacheInsertion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void recordNumberOfCacheEntriesEvicted(int count) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumberOfManagedLedgers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCacheUsedSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCacheMaxSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getCacheHitsRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCacheHitsTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getCacheMissesRate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCacheMissesTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getCacheHitsThroughput() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCacheHitsBytesTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double getCacheMissesThroughput() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCacheMissesBytesTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfCacheEvictions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getNumberOfCacheEvictionsTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCacheInsertedEntriesCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCacheEvictedEntriesCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getCacheEntriesCount() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
