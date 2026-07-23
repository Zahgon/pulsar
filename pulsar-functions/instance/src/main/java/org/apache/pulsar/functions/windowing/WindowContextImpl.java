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
package org.apache.pulsar.functions.windowing;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.functions.api.Context;
import org.apache.pulsar.functions.api.WindowContext;
import org.slf4j.Logger;

public class WindowContextImpl implements WindowContext {

    private Context context;

    public WindowContextImpl(Context context) {
        this.context = context;
    }

    @Override
    public String getTenant() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getNamespace() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getFunctionName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getFunctionId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getInstanceId() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int getNumInstances() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getFunctionVersion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Collection<String> getInputTopics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getOutputTopic() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getOutputSchemaType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Logger getLogger() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getSecret(String secretName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrCounter(String key, long amount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> incrCounterAsync(String key, long amount) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long getCounter(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Long> getCounterAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void putState(String key, ByteBuffer value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> putStateAsync(String key, ByteBuffer value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ByteBuffer getState(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<ByteBuffer> getStateAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void deleteState(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> deleteStateAsync(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Map<String, Object> getUserConfigMap() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Optional<Object> getUserConfigValue(String key) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Object getUserConfigValueOrDefault(String key, Object defaultValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void recordMetric(String metricName, double value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void fatal(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <T> CompletableFuture<Void> publish(String topicName, T object) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public CompletableFuture<Void> publish(String topicName, Object object, String schemaOrSerdeClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
