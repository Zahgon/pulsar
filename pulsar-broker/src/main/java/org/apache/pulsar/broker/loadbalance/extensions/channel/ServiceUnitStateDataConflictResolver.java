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

import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.StorageType.MetadataStore;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.StorageType.SystemTopic;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateData.state;
import com.google.common.annotations.VisibleForTesting;
import java.util.function.BiConsumer;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.topics.TopicCompactionStrategy;

public class ServiceUnitStateDataConflictResolver implements TopicCompactionStrategy<ServiceUnitStateData> {

    private final Schema<ServiceUnitStateData> schema;

    private BiConsumer<String, ServiceUnitStateData> skippedMsgHandler;

    private boolean checkBrokers = true;

    @Setter
    private ServiceUnitState.StorageType storageType = SystemTopic;

    public ServiceUnitStateDataConflictResolver() {
        schema = Schema.JSON(ServiceUnitStateData.class);
    }

    public void setSkippedMsgHandler(BiConsumer<String, ServiceUnitStateData> skippedMsgHandler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void handleSkippedMessage(String key, ServiceUnitStateData cur) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Schema<ServiceUnitStateData> getSchema() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    public void checkBrokers(boolean check) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean shouldKeepLeft(ServiceUnitStateData from, ServiceUnitStateData to) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private boolean notEquals(ServiceUnitStateData from, ServiceUnitStateData to) {
        return !StringUtils.equals(from.dstBroker(), to.dstBroker()) || !StringUtils.equals(from.sourceBroker(), to.sourceBroker());
    }

    private boolean invalidUnload(ServiceUnitStateData from, ServiceUnitStateData to) {
        return isBlank(to.sourceBroker()) || !from.dstBroker().equals(to.sourceBroker()) || from.dstBroker().equals(to.dstBroker());
    }
}
