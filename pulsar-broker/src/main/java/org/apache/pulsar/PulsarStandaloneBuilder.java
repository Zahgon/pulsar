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
package org.apache.pulsar;

import static org.apache.commons.lang3.StringUtils.isBlank;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.ServiceConfigurationUtils;

public final class PulsarStandaloneBuilder {

    private PulsarStandalone pulsarStandalone;

    private PulsarStandaloneBuilder() {
        pulsarStandalone = new PulsarStandalone();
        pulsarStandalone.setWipeData(true);
        pulsarStandalone.setNoFunctionsWorker(true);
    }

    public static PulsarStandaloneBuilder instance() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withConfig(ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withWipeData(boolean wipeData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withNumOfBk(int numOfBk) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withZkPort(int zkPort) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withBkPort(int bkPort) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withZkDir(String zkDir) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withBkDir(String bkDir) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withNoBroker(boolean noBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withOnlyBroker(boolean onlyBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withNoStreamStorage(boolean noStreamStorage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withStreamStoragePort(int streamStoragePort) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandaloneBuilder withAdvertisedAddress(String advertisedAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public PulsarStandalone build() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
