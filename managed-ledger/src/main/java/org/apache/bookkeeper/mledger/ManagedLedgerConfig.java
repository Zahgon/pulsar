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
package org.apache.bookkeeper.mledger;

import static com.google.common.base.Preconditions.checkArgument;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.client.EnsemblePlacementPolicy;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.common.annotation.InterfaceAudience;
import org.apache.bookkeeper.common.annotation.InterfaceStability;
import org.apache.bookkeeper.mledger.impl.NullLedgerOffloader;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.commons.collections4.MapUtils;
import org.apache.pulsar.common.util.collections.OpenLongPairRangeSet;

/**
 * Configuration class for a ManagedLedger.
 */
@InterfaceAudience.LimitedPrivate
@InterfaceStability.Stable
public class ManagedLedgerConfig {

    private boolean createIfMissing = true;

    private int maxUnackedRangesToPersist = 10000;

    private int maxBatchDeletedIndexToPersist = 10000;

    private boolean persistentUnackedRangesWithMultipleEntriesEnabled = false;

    private boolean deletionAtBatchIndexLevelEnabled = true;

    private int maxUnackedRangesToPersistInMetadataStore = 1000;

    private int maxEntriesPerLedger = 50000;

    private int maxSizePerLedgerMb = 100;

    private int minimumRolloverTimeMs = 0;

    private long maximumRolloverTimeMs = TimeUnit.HOURS.toMillis(4);

    private int ensembleSize = 3;

    private int writeQuorumSize = 2;

    private int ackQuorumSize = 2;

    private int metadataEnsembleSize = 3;

    private int metadataWriteQuorumSize = 2;

    private int metadataAckQuorumSize = 2;

    private int metadataMaxEntriesPerLedger = 50000;

    private int ledgerRolloverTimeout = 4 * 3600;

    private double throttleMarkDelete = 0;

    private Semaphore ledgerDeletionSemaphore;

    private ExecutorService ledgerDeleteExecutor;

    private long retentionTimeMs = 0;

    private long retentionSizeInMB = 0;

    private boolean autoSkipNonRecoverableData;

    private boolean ledgerForceRecovery;

    private boolean lazyCursorRecovery = false;

    private long metadataOperationsTimeoutSeconds = 60;

    private long readEntryTimeoutSeconds = 120;

    private long addEntryTimeoutSeconds = 120;

    private DigestType digestType = DigestType.CRC32C;

    private byte[] password = "".getBytes(StandardCharsets.UTF_8);

    private boolean unackedRangesOpenCacheSetEnabled = true;

    private Class<? extends EnsemblePlacementPolicy> bookKeeperEnsemblePlacementPolicyClassName;

    private Map<String, Object> bookKeeperEnsemblePlacementPolicyProperties;

    private LedgerOffloader ledgerOffloader = NullLedgerOffloader.INSTANCE;

    private int newEntriesCheckDelayInMillis = 10;

    private Clock clock = Clock.systemUTC();

    private ManagedLedgerInterceptor managedLedgerInterceptor;

    private Map<String, String> properties;

    private int inactiveLedgerRollOverTimeMs = 0;

    private long inactiveOffloadedLedgerEvictionTimeMs = 0;

    @Getter
    @Setter
    private boolean cacheEvictionByMarkDeletedPosition = false;

    @Getter
    @Setter
    private boolean cacheEvictionByExpectedReadCount = true;

    @Getter
    private long continueCachingAddedEntriesAfterLastActiveCursorLeavesMillis;

    private int minimumBacklogCursorsForCaching = 0;

    private int minimumBacklogEntriesForCaching = 1000;

    private int maxBacklogBetweenCursorsForCaching = 1000;

    private boolean triggerOffloadOnTopicLoad = false;

    @Getter
    @Setter
    private String storageClassName;

    @Getter
    @Setter
    private String shadowSourceName;

    @Getter
    private boolean persistIndividualAckAsLongArray;

    public boolean isCreateIfMissing() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setCreateIfMissing(boolean createIfMissing) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setPersistIndividualAckAsLongArray(boolean persistIndividualAckAsLongArray) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isLazyCursorRecovery() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setLazyCursorRecovery(boolean lazyCursorRecovery) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMaxEntriesPerLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMaxEntriesPerLedger(int maxEntriesPerLedger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMaxSizePerLedgerMb() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMaxSizePerLedgerMb(int maxSizePerLedgerMb) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMinimumRolloverTimeMs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMinimumRolloverTime(int minimumRolloverTime, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMaximumRolloverTimeMs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMaximumRolloverTime(int maximumRolloverTime, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getEnsembleSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setEnsembleSize(int ensembleSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getAckQuorumSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getWriteQuorumSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setWriteQuorumSize(int writeQuorumSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setAckQuorumSize(int ackQuorumSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DigestType getDigestType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setDigestType(DigestType digestType) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public byte[] getPassword() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setPassword(String password) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isUnackedRangesOpenCacheSetEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setUnackedRangesOpenCacheSetEnabled(boolean unackedRangesOpenCacheSetEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMetadataEnsemblesize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMetadataEnsembleSize(int metadataEnsembleSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMetadataAckQuorumSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMetadataWriteQuorumSize() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMetadataAckQuorumSize(int metadataAckQuorumSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMetadataWriteQuorumSize(int metadataWriteQuorumSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMetadataMaxEntriesPerLedger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMetadataMaxEntriesPerLedger(int metadataMaxEntriesPerLedger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getLedgerRolloverTimeout() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setLedgerRolloverTimeout(int ledgerRolloverTimeout) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double getThrottleMarkDelete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setThrottleMarkDelete(double throttleMarkDelete) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Semaphore getLedgerDeletionSemaphore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setLedgerDeletionSemaphore(Semaphore semaphore) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ExecutorService getLedgerDeleteExecutor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setLedgerDeleteExecutor(ExecutorService executor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setRetentionTime(int retentionTime, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getRetentionTimeMillis() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setRetentionSizeInMB(long retentionSizeInMB) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getRetentionSizeInMB() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isAutoSkipNonRecoverableData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAutoSkipNonRecoverableData(boolean skipNonRecoverableData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isLedgerForceRecovery() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setLedgerForceRecovery(boolean ledgerForceRecovery) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMaxUnackedRangesToPersist() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMaxBatchDeletedIndexToPersist() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMaxBatchDeletedIndexToPersist(int maxBatchDeletedIndexToPersist) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isPersistentUnackedRangesWithMultipleEntriesEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setPersistentUnackedRangesWithMultipleEntriesEnabled(boolean multipleEntriesEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMaxUnackedRangesToPersist(int maxUnackedRangesToPersist) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMaxUnackedRangesToPersistInMetadataStore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMaxUnackedRangesToPersistInMetadataStore(int maxUnackedRangesToPersistInMetadataStore) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public LedgerOffloader getLedgerOffloader() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setLedgerOffloader(LedgerOffloader offloader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Clock getClock() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setClock(Clock clock) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMetadataOperationsTimeoutSeconds() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setMetadataOperationsTimeoutSeconds(long metadataOperationsTimeoutSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getReadEntryTimeoutSeconds() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setReadEntryTimeoutSeconds(long readEntryTimeoutSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getAddEntryTimeoutSeconds() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerConfig setAddEntryTimeoutSeconds(long addEntryTimeoutSeconds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Class<? extends EnsemblePlacementPolicy> getBookKeeperEnsemblePlacementPolicyClassName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBookKeeperEnsemblePlacementPolicyClassName(Class<? extends EnsemblePlacementPolicy> bookKeeperEnsemblePlacementPolicyClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, Object> getBookKeeperEnsemblePlacementPolicyProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBookKeeperEnsemblePlacementPolicyProperties(Map<String, Object> bookKeeperEnsemblePlacementPolicyProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, String> getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setProperties(Map<String, String> properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isDeletionAtBatchIndexLevelEnabled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setDeletionAtBatchIndexLevelEnabled(boolean deletionAtBatchIndexLevelEnabled) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getNewEntriesCheckDelayInMillis() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNewEntriesCheckDelayInMillis(int newEntriesCheckDelayInMillis) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ManagedLedgerInterceptor getManagedLedgerInterceptor() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setManagedLedgerInterceptor(ManagedLedgerInterceptor managedLedgerInterceptor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getInactiveLedgerRollOverTimeMs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setInactiveLedgerRollOverTime(int inactiveLedgerRollOverTimeMs, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getInactiveOffloadedLedgerEvictionTimeMs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setInactiveOffloadedLedgerEvictionTime(long inactiveOffloadedLedgerEvictionTime, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMinimumBacklogCursorsForCaching() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMinimumBacklogCursorsForCaching(int minimumBacklogCursorsForCaching) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMinimumBacklogEntriesForCaching() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMinimumBacklogEntriesForCaching(int minimumBacklogEntriesForCaching) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getMaxBacklogBetweenCursorsForCaching() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMaxBacklogBetweenCursorsForCaching(int maxBacklogBetweenCursorsForCaching) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isTriggerOffloadOnTopicLoad() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setTriggerOffloadOnTopicLoad(boolean triggerOffloadOnTopicLoad) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getShadowSource() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static final String PROPERTY_SOURCE_TOPIC_KEY = "PULSAR.SHADOW_SOURCE";
}
