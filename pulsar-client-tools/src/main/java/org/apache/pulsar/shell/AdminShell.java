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
package org.apache.pulsar.shell;

import com.google.common.annotations.VisibleForTesting;
import java.util.Properties;
import org.apache.pulsar.admin.cli.PulsarAdminTool;
import org.apache.pulsar.internal.ShellCommandsProvider;
import picocli.CommandLine;
import picocli.CommandLine.Command;

/**
 * Pulsar Admin tool extension for Pulsar shell.
 */
@Command(description = "Admin console")
public class AdminShell extends PulsarAdminTool implements ShellCommandsProvider {

    public AdminShell(Properties properties) throws Exception {
        super(properties);
        setCommandName(getName());
    }

    @Override
    public String getName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getAdminUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CommandLine getCommander() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    boolean runCommand(String[] args) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
