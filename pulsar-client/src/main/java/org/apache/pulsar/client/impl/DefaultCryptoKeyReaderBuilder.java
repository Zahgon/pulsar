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
package org.apache.pulsar.client.impl;

import java.util.Map;
import org.apache.pulsar.client.impl.conf.DefaultCryptoKeyReaderConfigurationData;

public class DefaultCryptoKeyReaderBuilder implements Cloneable {

    private DefaultCryptoKeyReaderConfigurationData conf;

    DefaultCryptoKeyReaderBuilder() {
        this(new DefaultCryptoKeyReaderConfigurationData());
    }

    DefaultCryptoKeyReaderBuilder(DefaultCryptoKeyReaderConfigurationData conf) {
        this.conf = conf;
    }

    public DefaultCryptoKeyReaderBuilder defaultPublicKey(String defaultPublicKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DefaultCryptoKeyReaderBuilder defaultPrivateKey(String defaultPrivateKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DefaultCryptoKeyReaderBuilder publicKey(String keyName, String publicKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DefaultCryptoKeyReaderBuilder privateKey(String keyName, String privateKey) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DefaultCryptoKeyReaderBuilder publicKeys(Map<String, String> publicKeys) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DefaultCryptoKeyReaderBuilder privateKeys(Map<String, String> privateKeys) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public DefaultCryptoKeyReader build() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DefaultCryptoKeyReaderBuilder clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
