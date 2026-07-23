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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import picocli.CommandLine;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Spec;

public abstract class CliCommand implements Callable<Integer> {

    @Spec
    private CommandSpec commandSpec;

    static String validateNamespace(String namespace) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static String validateTopicName(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static String validatePersistentTopic(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static String validateNonPersistentTopic(String topic) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static MessageId validateMessageIdString(String resetMessageIdStr) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static MessageId validateMessageIdString(String resetMessageIdStr, int partitionIndex) throws PulsarAdminException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    Set<AuthAction> getAuthActions(List<String> actions) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    <T> void print(List<T> items) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    <K, V> void print(Map<K, V> items) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    <T> void print(T item) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    <T> void print(T item, boolean prettyPrint) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    <T> void prettyPrint(T item) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    <T> void plainPrint(T item) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static final ObjectMapper MAPPER = ObjectMapperFactory.create();

    private static final ObjectWriter WRITER = MAPPER.writerWithDefaultPrettyPrinter();

    // Picocli entrypoint.
    @Override
    public Integer call() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    abstract void run() throws Exception;

    protected class ParameterException extends CommandLine.ParameterException {

        public ParameterException(String msg) {
            super(commandSpec.commandLine(), msg);
        }

        public ParameterException(String msg, Throwable e) {
            super(commandSpec.commandLine(), msg, e);
        }
    }
}
