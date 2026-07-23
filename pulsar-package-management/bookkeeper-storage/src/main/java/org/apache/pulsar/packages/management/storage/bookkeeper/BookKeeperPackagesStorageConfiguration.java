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
package org.apache.pulsar.packages.management.storage.bookkeeper;

import java.util.Properties;
import org.apache.pulsar.packages.management.core.PackagesStorageConfiguration;
import org.apache.pulsar.packages.management.core.impl.DefaultPackagesStorageConfiguration;

public class BookKeeperPackagesStorageConfiguration implements PackagesStorageConfiguration {

    private final PackagesStorageConfiguration configuration;

    BookKeeperPackagesStorageConfiguration() {
        this.configuration = new DefaultPackagesStorageConfiguration();
    }

    BookKeeperPackagesStorageConfiguration(PackagesStorageConfiguration configuration) {
        this.configuration = configuration;
    }

    int getPackagesReplicas() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    String getZookeeperServers() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    String getMetadataStoreUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    String getPackagesManagementLedgerRootPath() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    String getBookkeeperClientAuthenticationPlugin() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    String getBookkeeperClientAuthenticationParametersName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    String getBookkeeperClientAuthenticationParameters() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Properties getProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getProperty(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setProperty(String key, String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void setProperty(Properties properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
