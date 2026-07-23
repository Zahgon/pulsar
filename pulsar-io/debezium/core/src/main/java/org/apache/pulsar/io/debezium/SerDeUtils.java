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
package org.apache.pulsar.io.debezium;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.util.Base64;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SerDeUtils {

    public static Object deserialize(String objectBase64Encoded, ClassLoader classLoader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String serialize(Object obj) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static class PulsarClientBuilderInputStream extends ObjectInputStream {

        private final ClassLoader classLoader;

        public PulsarClientBuilderInputStream(InputStream in, ClassLoader ldr) throws IOException {
            super(in);
            this.classLoader = ldr;
        }

        protected Class resolveClass(ObjectStreamClass desc) throws IOException, ClassNotFoundException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
