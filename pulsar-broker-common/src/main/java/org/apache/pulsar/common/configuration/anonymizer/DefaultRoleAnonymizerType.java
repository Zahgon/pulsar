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
package org.apache.pulsar.common.configuration.anonymizer;

import io.netty.util.concurrent.FastThreadLocal;
import java.security.MessageDigest;
import java.util.Base64;

public enum DefaultRoleAnonymizerType {

    NONE {

        @Override
        public String anonymize(String role) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    , REDACTED {

        @Override
        public String anonymize(String role) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    , SHA256 {

        private static final String PREFIX = "SHA-256:";

        private static final FastThreadLocal<MessageDigest> DIGEST = new FastThreadLocal<MessageDigest>() {

            @Override
            protected MessageDigest initialValue() throws Exception {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };

        @Override
        public String anonymize(String role) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    , MD5 {

        private static final String PREFIX = "MD5:";

        private static final FastThreadLocal<MessageDigest> DIGEST = new FastThreadLocal<MessageDigest>() {

            @Override
            protected MessageDigest initialValue() throws Exception {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        };

        @Override
        public String anonymize(String role) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    ;

    private static final String REDACTED_VALUE = "[REDACTED]";

    public abstract String anonymize(String role);
}
