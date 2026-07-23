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
package org.apache.pulsar.broker.service.schema;

import static java.util.Objects.isNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.apache.pulsar.broker.service.schema.BookkeeperSchemaStorage.Functions.newSchemaEntry;
import static org.apache.pulsar.metadata.api.MetadataStoreException.AlreadyExistsException;
import static org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.impl.LedgerMetadataUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.SchemaException;
import org.apache.pulsar.common.policies.data.SchemaMetadata;
import org.apache.pulsar.common.protocol.schema.SchemaStorage;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.protocol.schema.StoredSchema;
import org.apache.pulsar.common.schema.LongSchemaVersion;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BookkeeperSchemaStorage implements SchemaStorage {

    private static final Logger log = LoggerFactory.getLogger(BookkeeperSchemaStorage.class);

    private static final String SchemaPath = "/schemas";

    private static final byte[] LedgerPassword = "".getBytes();

    private final MetadataStoreExtended store;

    private final PulsarService pulsar;

    private final MetadataCache<SchemaLocator> locatorEntryCache;

    private final ServiceConfiguration config;

    private BookKeeper bookKeeper;

    private final ConcurrentMap<String, CompletableFuture<StoredSchema>> readSchemaOperations = new ConcurrentHashMap<>();

    @VisibleForTesting
    BookkeeperSchemaStorage(PulsarService pulsar) {
        this.pulsar = pulsar;
        this.store = pulsar.getLocalMetadataStore();
        this.config = pulsar.getConfiguration();
        this.locatorEntryCache = store.getMetadataCache(new MetadataSerde<SchemaLocator>() {

            @Override
            public byte[] serialize(String path, SchemaLocator value) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public SchemaLocator deserialize(String path, byte[] content, Stat stat) throws IOException {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        });
    }

    @Override
    public void start() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<SchemaVersion> put(String key, byte[] value, byte[] hash) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<SchemaVersion> put(String key, Function<CompletableFuture<List<CompletableFuture<StoredSchema>>>, CompletableFuture<Pair<byte[], byte[]>>> fn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void put(String key, Function<CompletableFuture<List<CompletableFuture<StoredSchema>>>, CompletableFuture<Pair<byte[], byte[]>>> fn, CompletableFuture<SchemaVersion> promise) {
        CompletableFuture<Pair<Optional<LocatorEntry>, List<CompletableFuture<StoredSchema>>>> schemasWithLocator = getAllWithLocator(key);
        schemasWithLocator.thenCompose(pair -> fn.apply(completedFuture(pair.getRight())).thenCompose(p -> {
            // The schema is existed
            if (p == null) {
                return CompletableFuture.completedFuture(null);
            }
            return putSchema(key, p.getLeft(), p.getRight(), pair.getLeft());
        }).thenApply(version -> {
            return version != null ? new LongSchemaVersion(version) : null;
        })).whenComplete((v, ex) -> {
            if (ex == null) {
                promise.complete(v);
            } else {
                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                if (cause instanceof AlreadyExistsException || cause instanceof BadVersionException) {
                    put(key, fn, promise);
                } else {
                    promise.completeExceptionally(ex);
                }
            }
        });
    }

    @Override
    public CompletableFuture<StoredSchema> get(String key, SchemaVersion version) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<List<CompletableFuture<StoredSchema>>> getAll(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Pair<Optional<LocatorEntry>, List<CompletableFuture<StoredSchema>>>> getAllWithLocator(String key) {
        return getLocator(key).thenApply(locator -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Get all schemas - locator: {}", key, locator);
            }
            if (locator.isEmpty()) {
                return Pair.of(locator, Collections.emptyList());
            }
            SchemaLocator schemaLocator = locator.get().locator;
            List<CompletableFuture<StoredSchema>> list = new ArrayList<>();
            for (int i = 0; i < schemaLocator.getIndexsCount(); i++) {
                IndexEntry indexEntry = schemaLocator.getIndexAt(i);
                list.add(readSchemaEntry(indexEntry.getPosition()).thenApply(entry -> new StoredSchema(entry.getSchemaData(), new LongSchemaVersion(indexEntry.getVersion()))));
            }
            return Pair.of(locator, list);
        });
    }

    CompletableFuture<Optional<LocatorEntry>> getLocator(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public List<Long> getSchemaLedgerList(String key) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    BookKeeper getBookKeeper() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<SchemaVersion> delete(String key, boolean forcefully) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<SchemaVersion> delete(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    private CompletableFuture<StoredSchema> getSchema(String schemaId) {
        // There's already a schema read operation in progress. Just piggyback on that
        return readSchemaOperations.computeIfAbsent(schemaId, key -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Fetching schema from store", schemaId);
            }
            return getSchemaLocator(getSchemaPath(schemaId)).thenCompose(locator -> {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Got schema locator {}", schemaId, locator);
                }
                if (!locator.isPresent()) {
                    return completedFuture(null);
                }
                SchemaLocator schemaLocator = locator.get().locator;
                return readSchemaEntry(schemaLocator.getInfo().getPosition()).thenApply(entry -> new StoredSchema(entry.getSchemaData(), new LongSchemaVersion(schemaLocator.getInfo().getVersion())));
            });
        }).whenComplete((res, ex) -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Get operation completed. res={} -- ex={}", schemaId, res, ex);
            }
            readSchemaOperations.remove(schemaId);
        });
    }

    @Override
    public SchemaVersion versionFromBytes(byte[] version) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    private CompletableFuture<StoredSchema> getSchema(String schemaId, long version) {
        if (log.isDebugEnabled()) {
            log.debug("[{}] Get schema - version: {}", schemaId, version);
        }
        return getSchemaLocator(getSchemaPath(schemaId)).thenCompose(locator -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Get schema - version: {} - locator: {}", schemaId, version, locator);
            }
            if (!locator.isPresent()) {
                return completedFuture(null);
            }
            SchemaLocator schemaLocator = locator.get().locator;
            if (version > schemaLocator.getInfo().getVersion()) {
                return completedFuture(null);
            }
            List<IndexEntry> indexList = new ArrayList<>(schemaLocator.getIndexsCount());
            for (int i = 0; i < schemaLocator.getIndexsCount(); i++) {
                indexList.add(schemaLocator.getIndexAt(i));
            }
            return findSchemaEntryByVersion(indexList, version).thenApply(entry -> new StoredSchema(entry.getSchemaData(), new LongSchemaVersion(version)));
        });
    }

    @NonNull
    private CompletableFuture<Long> putSchema(String schemaId, byte[] data, byte[] hash) {
        return getSchemaLocator(getSchemaPath(schemaId)).thenCompose(optLocatorEntry -> putSchema(schemaId, data, hash, optLocatorEntry));
    }

    private CompletableFuture<Long> putSchema(String schemaId, byte[] data, byte[] hash, Optional<LocatorEntry> optLocatorEntry) {
        if (optLocatorEntry.isPresent()) {
            SchemaLocator locator = optLocatorEntry.get().locator;
            if (log.isDebugEnabled()) {
                log.debug("[{}] findSchemaEntryByHash - hash={}", schemaId, hash);
            }
            //don't check the schema whether already exist
            List<IndexEntry> indexList = new ArrayList<>(locator.getIndexsCount());
            for (int i = 0; i < locator.getIndexsCount(); i++) {
                indexList.add(locator.getIndexAt(i));
            }
            return readSchemaEntry(indexList.get(0).getPosition()).thenCompose(schemaEntry -> addNewSchemaEntryToStore(schemaId, indexList, data).thenCompose(position -> updateSchemaLocator(schemaId, optLocatorEntry.get(), position, hash)));
        } else {
            return createNewSchema(schemaId, data, hash);
        }
    }

    private CompletableFuture<Long> createNewSchema(String schemaId, byte[] data, byte[] hash) {
        // Step 1: Store the schema data into a new BookKeeper ledger
        IndexEntry emptyIndex = new IndexEntry();
        emptyIndex.setVersion(0);
        emptyIndex.setHash(hash);
        emptyIndex.setPosition().setEntryId(-1L).setLedgerId(-1L);
        CompletableFuture<PositionInfo> stored = addNewSchemaEntryToStore(schemaId, Collections.singletonList(emptyIndex), data);
        return stored.thenCompose(position -> {
            // Step 2: Create the schema locator z-node pointing to the ledger
            IndexEntry info = new IndexEntry();
            info.setVersion(0);
            info.setPosition().copyFrom(position);
            info.setHash(hash);
            SchemaLocator locator = new SchemaLocator();
            locator.setInfo().copyFrom(info);
            locator.addIndex().copyFrom(info);
            // Step 3: Handle failure by cleaning up the orphan ledger
            // if concurrent schema creation caused a CAS conflict
            return createSchemaLocator(getSchemaPath(schemaId), locator).thenApply(ignore -> 0L).exceptionallyCompose(ex -> {
                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                log.warn("Failed to create schema locator with position, schemaId {}, ledgerId {}", schemaId, position.getLedgerId(), cause);
                if (cause instanceof AlreadyExistsException || cause instanceof BadVersionException) {
                    return deleteLedgerAsync(schemaId, position.getLedgerId(), "schema locator creation failed").thenCompose(__ -> FutureUtil.failedFuture(cause));
                }
                return FutureUtil.failedFuture(cause);
            });
        });
    }

    @NonNull
    private CompletableFuture<Long> deleteSchema(String schemaId, boolean forcefully) {
        return (forcefully ? CompletableFuture.completedFuture(null) : ignoreUnrecoverableBKException(getSchema(schemaId))).thenCompose(schemaAndVersion -> {
            if (!forcefully && isNull(schemaAndVersion)) {
                return completedFuture(null);
            } else {
                // The version is only for the compatibility of the current interface
                final long version = -1;
                CompletableFuture<Long> future = new CompletableFuture<>();
                getLocator(schemaId).whenComplete((locator, ex) -> {
                    if (ex != null) {
                        future.completeExceptionally(ex);
                    } else {
                        if (!locator.isPresent()) {
                            future.complete(null);
                            return;
                        }
                        SchemaLocator schemaLocator = locator.get().locator;
                        List<CompletableFuture<Void>> deleteFutures = new ArrayList<>(schemaLocator.getIndexsCount());
                        for (int i = 0; i < schemaLocator.getIndexsCount(); i++) {
                            IndexEntry indexEntry = schemaLocator.getIndexAt(i);
                            final long ledgerId = indexEntry.getPosition().getLedgerId();
                            CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
                            deleteFutures.add(deleteFuture);
                            bookKeeper.asyncDeleteLedger(ledgerId, (int rc, Object cnx) -> {
                                if (rc != BKException.Code.OK) {
                                    // It's not a serious error, we didn't need call future.completeExceptionally()
                                    log.warn("Failed to delete ledger {} of {}: {}", ledgerId, schemaId, rc);
                                }
                                deleteFuture.complete(null);
                            }, null);
                        }
                        FutureUtil.waitForAll(deleteFutures).whenComplete((v, e) -> {
                            final String path = getSchemaPath(schemaId);
                            store.delete(path, Optional.empty()).thenRun(() -> {
                                future.complete(version);
                            }).exceptionally(zkException -> {
                                if (zkException.getCause() instanceof MetadataStoreException.NotFoundException) {
                                    // The znode has been deleted by others.
                                    // In some cases, the program may enter this logic.
                                    // Since the znode is gone, we don’t need to deal with it.
                                    if (log.isDebugEnabled()) {
                                        log.debug("No node for schema path: {}", path);
                                    }
                                    future.complete(null);
                                } else {
                                    future.completeExceptionally(zkException);
                                }
                                return null;
                            });
                        });
                    }
                });
                return future;
            }
        });
    }

    @NonNull
    private static String getSchemaPath(String schemaId) {
        return SchemaPath + "/" + schemaId;
    }

    @NonNull
    private CompletableFuture<PositionInfo> addNewSchemaEntryToStore(String schemaId, List<IndexEntry> index, byte[] data) {
        SchemaEntry schemaEntry = newSchemaEntry(index, data);
        return createLedger(schemaId).thenCompose(ledgerHandle -> {
            final long ledgerId = ledgerHandle.getId();
            return addEntry(ledgerHandle, schemaEntry).thenApply(entryId -> {
                ledgerHandle.closeAsync();
                return Functions.newPositionInfo(ledgerId, entryId);
            });
        });
    }

    @NonNull
    private CompletableFuture<Long> updateSchemaLocator(String schemaId, LocatorEntry locatorEntry, PositionInfo position, byte[] hash) {
        long nextVersion = locatorEntry.locator.getInfo().getVersion() + 1;
        SchemaLocator locator = locatorEntry.locator;
        IndexEntry info = new IndexEntry();
        info.setVersion(nextVersion);
        info.setPosition().copyFrom(position);
        info.setHash(hash);
        SchemaLocator newLocator = new SchemaLocator();
        newLocator.setInfo().copyFrom(info);
        for (int i = 0; i < locator.getIndexsCount(); i++) {
            newLocator.addIndex().copyFrom(locator.getIndexAt(i));
        }
        newLocator.addIndex().copyFrom(info);
        return updateSchemaLocator(getSchemaPath(schemaId), newLocator, locatorEntry.version).thenApply(ignore -> nextVersion).exceptionallyCompose(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            log.warn("Failed to update schema locator with position, schemaId {}, ledgerId {}", schemaId, position.getLedgerId(), cause);
            if (cause instanceof AlreadyExistsException || cause instanceof BadVersionException) {
                return deleteLedgerAsync(schemaId, position.getLedgerId(), "schema locator update failed").thenCompose(__ -> FutureUtil.failedFuture(cause));
            }
            return FutureUtil.failedFuture(cause);
        });
    }

    private CompletableFuture<Void> deleteLedgerAsync(String schemaId, long ledgerId, String reason) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            bookKeeper.asyncDeleteLedger(ledgerId, (rc, ctx) -> {
                if (rc != BKException.Code.OK) {
                    log.warn("Failed to delete orphan schema ledger, schemaId {}, ledgerId {}, reason {}, rc {}", schemaId, ledgerId, reason, rc);
                }
                future.complete(null);
            }, null);
        } catch (Throwable t) {
            log.warn("Failed to trigger orphan schema ledger deletion, schemaId {}, ledgerId {}, reason {}", schemaId, ledgerId, reason, t);
            future.complete(null);
        }
        return future;
    }

    @NonNull
    private CompletableFuture<SchemaEntry> findSchemaEntryByVersion(List<IndexEntry> index, long version) {
        if (index.isEmpty()) {
            return completedFuture(null);
        }
        IndexEntry lowest = index.get(0);
        if (version < lowest.getVersion()) {
            return readSchemaEntry(lowest.getPosition()).thenCompose(entry -> {
                List<IndexEntry> entryIndex = new ArrayList<>(entry.getIndexsCount());
                for (int i = 0; i < entry.getIndexsCount(); i++) {
                    entryIndex.add(entry.getIndexAt(i));
                }
                return findSchemaEntryByVersion(entryIndex, version);
            });
        }
        for (IndexEntry entry : index) {
            if (entry.getVersion() == version) {
                return readSchemaEntry(entry.getPosition());
            } else if (entry.getVersion() > version) {
                break;
            }
        }
        return completedFuture(null);
    }

    @NonNull
    private CompletableFuture<SchemaEntry> readSchemaEntry(PositionInfo position) {
        if (log.isDebugEnabled()) {
            log.debug("Reading schema entry from {}", position);
        }
        return openLedger(position.getLedgerId()).thenCompose((ledger) -> Functions.getLedgerEntry(ledger, position.getEntryId(), config.isSchemaLedgerForceRecovery()).thenCompose(entry -> closeLedger(ledger).thenApply(ignore -> entry))).thenCompose(Functions::parseSchemaEntry);
    }

    @NonNull
    private CompletableFuture<Void> updateSchemaLocator(String id, SchemaLocator schema, long version) {
        return store.put(id, schema.toByteArray(), Optional.of(version)).thenApply(__ -> null);
    }

    @NonNull
    private CompletableFuture<LocatorEntry> createSchemaLocator(String id, SchemaLocator locator) {
        return store.put(id, locator.toByteArray(), Optional.of(-1L)).thenApply(stat -> new LocatorEntry(locator, stat.getVersion()));
    }

    @NonNull
    private CompletableFuture<Optional<LocatorEntry>> getSchemaLocator(String schema) {
        return locatorEntryCache.getWithStats(schema).thenApply(o -> o.map(r -> new LocatorEntry(r.getValue(), r.getStat().getVersion())));
    }

    public CompletableFuture<SchemaMetadata> getSchemaMetadata(String schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    private CompletableFuture<Long> addEntry(LedgerHandle ledgerHandle, SchemaEntry entry) {
        final CompletableFuture<Long> future = new CompletableFuture<>();
        ledgerHandle.asyncAddEntry(entry.toByteArray(), (rc, handle, entryId, ctx) -> {
            if (rc != BKException.Code.OK) {
                future.completeExceptionally(bkException("Failed to add entry", rc, ledgerHandle.getId(), -1, config.isSchemaLedgerForceRecovery()));
            } else {
                future.complete(entryId);
            }
        }, null);
        return future;
    }

    @NonNull
    private CompletableFuture<LedgerHandle> createLedger(String schemaId) {
        Map<String, byte[]> metadata = LedgerMetadataUtils.buildMetadataForSchema(schemaId);
        final CompletableFuture<LedgerHandle> future = new CompletableFuture<>();
        try {
            bookKeeper.asyncCreateLedger(config.getManagedLedgerDefaultEnsembleSize(), config.getManagedLedgerDefaultWriteQuorum(), config.getManagedLedgerDefaultAckQuorum(), BookKeeper.DigestType.fromApiDigestType(config.getManagedLedgerDigestType()), LedgerPassword, (rc, handle, ctx) -> {
                if (rc != BKException.Code.OK) {
                    future.completeExceptionally(bkException("Failed to create ledger", rc, -1, -1, config.isSchemaLedgerForceRecovery()));
                } else {
                    future.complete(handle);
                }
            }, null, metadata);
        } catch (Throwable t) {
            log.error("[{}] Encountered unexpected error when creating schema ledger", schemaId, t);
            return FutureUtil.failedFuture(t);
        }
        return future;
    }

    @NonNull
    private CompletableFuture<LedgerHandle> openLedger(Long ledgerId) {
        final CompletableFuture<LedgerHandle> future = new CompletableFuture<>();
        bookKeeper.asyncOpenLedger(ledgerId, BookKeeper.DigestType.fromApiDigestType(config.getManagedLedgerDigestType()), LedgerPassword, (rc, handle, ctx) -> {
            if (rc != BKException.Code.OK) {
                future.completeExceptionally(bkException("Failed to open ledger", rc, ledgerId, -1, config.isSchemaLedgerForceRecovery()));
            } else {
                future.complete(handle);
            }
        }, null, true);
        return future;
    }

    @NonNull
    private CompletableFuture<Void> closeLedger(LedgerHandle ledgerHandle) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        ledgerHandle.asyncClose((rc, handle, ctx) -> {
            if (rc != BKException.Code.OK) {
                future.completeExceptionally(bkException("Failed to close ledger", rc, ledgerHandle.getId(), -1, config.isSchemaLedgerForceRecovery()));
            } else {
                future.complete(null);
            }
        }, null);
        return future;
    }

    public CompletableFuture<List<Long>> getStoreLedgerIdsBySchemaId(String schemaId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    interface Functions {

        static CompletableFuture<LedgerEntry> getLedgerEntry(LedgerHandle ledger, long entry, boolean forceRecovery) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static CompletableFuture<SchemaEntry> parseSchemaEntry(LedgerEntry ledgerEntry) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static SchemaEntry newSchemaEntry(List<IndexEntry> index, byte[] data) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static PositionInfo newPositionInfo(long ledgerId, long entryId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static class LocatorEntry {

        final SchemaLocator locator;

        final long version;

        LocatorEntry(SchemaLocator locator, long version) {
            this.locator = locator;
            this.version = version;
        }
    }

    public static Exception bkException(String operation, int rc, long ledgerId, long entryId, boolean forceRecovery) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> CompletableFuture<T> ignoreUnrecoverableBKException(CompletableFuture<T> source) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
