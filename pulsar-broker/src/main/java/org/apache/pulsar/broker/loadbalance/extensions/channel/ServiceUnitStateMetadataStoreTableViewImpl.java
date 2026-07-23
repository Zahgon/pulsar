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
package org.apache.pulsar.broker.loadbalance.extensions.channel;

import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.StorageType.MetadataStore;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.MetadataSessionExpiredPolicy;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreTableView;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.tableview.impl.MetadataStoreTableViewImpl;

@Slf4j
public class ServiceUnitStateMetadataStoreTableViewImpl extends ServiceUnitStateTableViewBase {

    public static final String PATH_PREFIX = "/service_unit_state";

    private static final String VALID_PATH_REG_EX = "^\\/service_unit_state\\/.*\\/0x[0-9a-fA-F]{8}_0x[0-9a-fA-F]{8}$";

    private static final Pattern VALID_PATH_PATTERN;

    static {
        try {
            VALID_PATH_PATTERN = Pattern.compile(VALID_PATH_REG_EX);
        } catch (PatternSyntaxException error) {
            log.error("Invalid regular expression {}", VALID_PATH_REG_EX, error);
            throw new IllegalArgumentException(error);
        }
    }

    private ServiceUnitStateDataConflictResolver conflictResolver;

    private volatile MetadataStoreTableView<ServiceUnitStateData> tableview;

    @Override
    public void start(PulsarService pulsar, BiConsumer<String, ServiceUnitStateData> tailItemListener, BiConsumer<String, ServiceUnitStateData> existingItemListener, BiConsumer<String, ServiceUnitStateData> outdatedItemListeners) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void handleTableViewShutDownEvent(Throwable throwable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean resolveConflict(ServiceUnitStateData prev, ServiceUnitStateData cur) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected boolean validateServiceUnitPath(String path) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean isValidState() {
        if (tableview == null) {
            return false;
        }
        return true;
    }

    @Override
    public ServiceUnitStateData get(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> put(String key, @NonNull ServiceUnitStateData value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void flush(long waitDurationInMillis) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isMetadataStoreBased() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> delete(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Set<Map.Entry<String, ServiceUnitStateData>> entrySet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
