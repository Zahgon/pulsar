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

import java.util.Map;
import java.util.function.Supplier;
import org.apache.pulsar.client.api.PulsarClientException.UnsupportedAuthenticationException;
import org.apache.pulsar.client.internal.DefaultImplementation;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;

/**
 * Factory class that allows to create {@link Authentication} instances
 * for all the supported authentication methods.
 */
@InterfaceAudience.LimitedPrivate
@InterfaceStability.Stable
public final class AuthenticationFactory {

    public static Authentication token(String token) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Authentication token(Supplier<String> tokenSupplier) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // CHECKSTYLE.OFF: MethodName
    public static Authentication TLS(String certFilePath, String keyFilePath) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // CHECKSTYLE.ON: MethodName
    public static Authentication create(String authPluginClassName, String authParamsString) throws UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Authentication create(String authPluginClassName, Map<String, String> authParams) throws UnsupportedAuthenticationException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
