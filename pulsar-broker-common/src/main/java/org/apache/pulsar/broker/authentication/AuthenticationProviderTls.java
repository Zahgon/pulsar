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
package org.apache.pulsar.broker.authentication;

import java.io.IOException;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import javax.naming.AuthenticationException;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.authentication.metrics.AuthenticationMetrics;

public class AuthenticationProviderTls implements AuthenticationProvider {

    private AuthenticationMetrics authenticationMetrics;

    private enum ErrorCode {

        UNKNOWN,
        INVALID_CERTS,
        // invalid common name
        INVALID_CN
    }

    @Override
    public void close() throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initialize(ServiceConfiguration config) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void initialize(Context context) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String getAuthMethodName() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void incrementFailureMetric(Enum<?> errorCode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String authenticate(AuthenticationDataSource authData) throws AuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
