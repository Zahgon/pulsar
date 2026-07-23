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
package org.apache.pulsar.common.util;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.net.URLClassLoader;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Utils related to reflections.
 */
public class Reflections {

    private static final Map<Class<?>, Constructor<?>> constructorCache = new ConcurrentHashMap<>();

    private static final Map PRIMITIVE_NAME_TYPE_MAP = new HashMap();

    static {
        PRIMITIVE_NAME_TYPE_MAP.put("boolean", Boolean.TYPE);
        PRIMITIVE_NAME_TYPE_MAP.put("byte", Byte.TYPE);
        PRIMITIVE_NAME_TYPE_MAP.put("char", Character.TYPE);
        PRIMITIVE_NAME_TYPE_MAP.put("short", Short.TYPE);
        PRIMITIVE_NAME_TYPE_MAP.put("int", Integer.TYPE);
        PRIMITIVE_NAME_TYPE_MAP.put("long", Long.TYPE);
        PRIMITIVE_NAME_TYPE_MAP.put("float", Float.TYPE);
        PRIMITIVE_NAME_TYPE_MAP.put("double", Double.TYPE);
    }

    public static <T> T createInstance(String userClassName, Class<T> xface, ClassLoader classLoader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Object createInstance(String userClassName, ClassLoader classLoader) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Object createInstance(String userClassName, ClassLoader classLoader, Object[] params, Class[] paramTypes) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Object createInstance(String userClassName, java.io.File jar) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean classExistsInJar(java.io.File jar, String fqcn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean classExists(String fqcn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean classInJarImplementsIface(java.io.File jar, String fqcn, Class xface) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean classImplementsIface(String fqcn, Class xface) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static boolean isPrimitive(String type) {
        return PRIMITIVE_NAME_TYPE_MAP.containsKey(type);
    }

    public static Class loadClass(String className, ClassLoader classLoader) throws ClassNotFoundException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static List<Field> getAllFields(Class<?> type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
