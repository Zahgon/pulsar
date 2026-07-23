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
package org.apache.pulsar.functions.utils.io;

import java.nio.file.Path;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.io.ConfigFieldDefinition;
import org.apache.pulsar.common.io.ConnectorDefinition;
import org.apache.pulsar.functions.utils.FunctionFilePackage;
import org.apache.pulsar.functions.utils.ValidatableFunctionPackage;

public class Connector implements AutoCloseable {

    private final Path archivePath;

    /**
     * MD5 hex of archive file contents; empty when {@link #archivePath} is null (test doubles).
     */
    private final String archiveMd5Hex;

    private final String narExtractionDirectory;

    private final boolean enableClassloading;

    private ValidatableFunctionPackage connectorFunctionPackage;

    private List<ConfigFieldDefinition> sourceConfigFieldDefinitions;

    private List<ConfigFieldDefinition> sinkConfigFieldDefinitions;

    private ConnectorDefinition connectorDefinition;

    private boolean closed;

    public Connector(Path archivePath, ConnectorDefinition connectorDefinition, String narExtractionDirectory, boolean enableClassloading) {
        this(archivePath, connectorDefinition, narExtractionDirectory, enableClassloading, null);
    }

    /**
     * @param precomputedArchiveMd5Hex MD5 hex of {@code archivePath} contents; if null and path is non-null,
     *                                   the hash is computed once at construction time.
     */
    public Connector(Path archivePath, ConnectorDefinition connectorDefinition, String narExtractionDirectory, boolean enableClassloading, String precomputedArchiveMd5Hex) {
        this.archivePath = archivePath;
        this.connectorDefinition = connectorDefinition;
        this.narExtractionDirectory = narExtractionDirectory;
        this.enableClassloading = enableClassloading;
        if (archivePath != null) {
            try {
                this.archiveMd5Hex = precomputedArchiveMd5Hex != null ? precomputedArchiveMd5Hex : ConnectorUtils.computeArchiveMd5Hex(archivePath);
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        } else {
            this.archiveMd5Hex = "";
        }
    }

    public Path getArchivePath() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getArchiveMd5Hex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized ValidatableFunctionPackage getConnectorFunctionPackage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void checkState() {
        if (closed) {
            throw new IllegalStateException("Connector is already closed");
        }
    }

    public synchronized List<ConfigFieldDefinition> getSourceConfigFieldDefinitions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public synchronized List<ConfigFieldDefinition> getSinkConfigFieldDefinitions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ConnectorDefinition getConnectorDefinition() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public synchronized void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
