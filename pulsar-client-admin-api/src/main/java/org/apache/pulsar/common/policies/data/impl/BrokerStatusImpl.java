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
package org.apache.pulsar.common.policies.data.impl;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.pulsar.common.policies.data.BrokerStatus;

/**
 * Information about the broker status.
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public final class BrokerStatusImpl implements BrokerStatus {

    private String brokerAddress;

    private boolean active;

    private int loadFactor;

    public static BrokerStatusImplBuilder builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int compareTo(BrokerStatus other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class BrokerStatusImplBuilder implements BrokerStatus.Builder {

        private String brokerAddress;

        private boolean active;

        private int loadFactor;

        public BrokerStatusImplBuilder brokerAddress(String brokerAddress) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BrokerStatusImplBuilder active(boolean active) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BrokerStatusImplBuilder loadFactor(int loadFactor) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BrokerStatusImpl build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
