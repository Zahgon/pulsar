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
package org.apache.pulsar.admin.cli.examples;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.admin.cli.extensions.CommandExecutionContext;
import org.apache.pulsar.admin.cli.extensions.CustomCommand;
import org.apache.pulsar.admin.cli.extensions.CustomCommandFactory;
import org.apache.pulsar.admin.cli.extensions.CustomCommandGroup;
import org.apache.pulsar.admin.cli.extensions.ParameterDescriptor;
import org.apache.pulsar.admin.cli.extensions.ParameterType;
import org.apache.pulsar.common.policies.data.TopicStats;

@Slf4j
public class MyCommandFactory implements CustomCommandFactory {

    @Override
    public List<CustomCommandGroup> commandGroups(CommandExecutionContext context) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static class MyCustomCommandGroup implements CustomCommandGroup {

        @Override
        public String name() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String description() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public List<CustomCommand> commands(CommandExecutionContext context) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        private static class Command1 implements CustomCommand {

            @Override
            public String name() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public String description() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public List<ParameterDescriptor> parameters() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public boolean execute(Map<String, Object> parameters, CommandExecutionContext context) throws Exception {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }

        private static class Command2 implements CustomCommand {

            @Override
            public String name() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public String description() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public List<ParameterDescriptor> parameters() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public boolean execute(Map<String, Object> parameters, CommandExecutionContext context) throws Exception {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }
    }
}
