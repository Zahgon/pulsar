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
package org.apache.pulsar.client.admin.utils;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import lombok.experimental.UtilityClass;

@UtilityClass
public class ReflectionUtils {

    interface SupplierWithException<T> {

        T get() throws Exception;
    }

    public static <T> T newBuilder(String className) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> T catchExceptions(SupplierWithException<T> s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    static <T> Class<T> newClassInstance(String className) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> Constructor<T> getConstructor(String className, Class<?>... argTypes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> Method getStaticMethod(String className, String method, Class<?>... argTypes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
