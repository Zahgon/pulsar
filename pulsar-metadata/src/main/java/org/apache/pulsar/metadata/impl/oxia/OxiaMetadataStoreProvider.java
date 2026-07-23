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
package org.apache.pulsar.metadata.impl.oxia;

import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.OxiaClientBuilder;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import lombok.NonNull;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreProvider;

public class OxiaMetadataStoreProvider implements MetadataStoreProvider {

    // declare the specific namespace to avoid any changes in the future.
    public static final String DefaultNamespace = "default";

    public static final String OXIA_SCHEME = "oxia";

    public static final String OXIA_SCHEME_IDENTIFIER = OXIA_SCHEME + ":";

    @Override
    public String urlScheme() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    @NonNull
    public MetadataStore create(String metadataURL, MetadataStoreConfig metadataStoreConfig, boolean enableSessionWatcher) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    Pair<String, String> getServiceAddressAndNamespace(String metadataURL) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public AsyncOxiaClient getOxiaClient(String metadataURL) throws MetadataStoreException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
