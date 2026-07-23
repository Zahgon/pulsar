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
package org.apache.pulsar.client.api;

import static java.nio.charset.StandardCharsets.UTF_8;
import java.io.InputStream;
import java.io.Serializable;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.util.Map;
import java.util.Set;
import javax.naming.AuthenticationException;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;

/**
 * Interface for accessing data which are used in variety of authentication schemes on client side.
 */
@InterfaceAudience.LimitedPrivate
@InterfaceStability.Stable
public interface AuthenticationDataProvider extends Serializable {

    String PULSAR_AUTH_METHOD_NAME = "X-Pulsar-Auth-Method-Name";

    /*
     * TLS
     */
    default boolean hasDataForTls() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Certificate[] getTlsCertificates() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default String getTlsCertificateFilePath() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default PrivateKey getTlsPrivateKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default String getTlsPrivateKeyFilePath() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default InputStream getTlsTrustStoreStream() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default KeyStoreParams getTlsKeyStoreParams() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /*
     * HTTP
     */
    default boolean hasDataForHttp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default String getHttpAuthType() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default Set<Map.Entry<String, String>> getHttpHeaders() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /*
     * Command
     */
    default boolean hasDataFromCommand() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default String getCommandData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    default AuthData authenticate(AuthData data) throws AuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
