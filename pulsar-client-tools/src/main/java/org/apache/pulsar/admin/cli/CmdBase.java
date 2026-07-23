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
package org.apache.pulsar.admin.cli;

import static org.apache.pulsar.client.admin.internal.BaseResource.getApiException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.PulsarAdminImpl;
import picocli.CommandLine;

public abstract class CmdBase {

    private final CommandLine commander;

    private final Supplier<PulsarAdmin> adminSupplier;

    /**
     * Default request timeout in milliseconds.
     * Used if not found from configuration data in {@link #getRequestTimeoutMs()}
     */
    private static final long DEFAULT_REQUEST_TIMEOUT_MILLIS = 60000;

    public CmdBase(String cmdName, Supplier<PulsarAdmin> adminSupplier) {
        this.adminSupplier = adminSupplier;
        commander = new CommandLine(this);
        commander.setCommandName(cmdName);
    }

    public boolean run(String[] args) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected PulsarAdmin getAdmin() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected long getRequestTimeoutMs() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected <T> T sync(Supplier<CompletableFuture<T>> executor) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Map<String, String> parseListKeyValueMap(List<String> metadata) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // Used to register the subcomand.
    protected CommandLine getCommander() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void addCommand(String name, Object cmd) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void addCommand(String name, Object cmd, String... aliases) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected class ParameterException extends CommandLine.ParameterException {

        public ParameterException(String msg) {
            super(commander, msg);
        }

        public ParameterException(String msg, Throwable e) {
            super(commander, msg, e);
        }
    }
}
