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

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import com.fasterxml.jackson.databind.util.EnumResolver;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;

/**
 * Generic value converter.
 *
 * <p><h3>Use examples</h3>
 *
 * <pre>
 * String o1 = String.valueOf(1);
 * ;
 * Integer i = FieldParser.convert(o1, Integer.class);
 * System.out.println(i); // 1
 *
 * </pre>
 */
public final class FieldParser {

    private static final Map<String, Method> CONVERTERS = new HashMap<>();

    private static final Map<Class<?>, Class<?>> WRAPPER_TYPES = new HashMap<>();

    static {
        // Preload converters and wrapperTypes.
        initConverters();
        initWrappers();
    }

    @SuppressWarnings("unchecked")
    public static <T> T convert(Object from, Class<T> to) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> void update(Map<String, String> properties, T obj) throws IllegalArgumentException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Object value(String strValue, Field field) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> void setEmptyValue(String strValue, Field field, T obj) throws IllegalArgumentException, IllegalAccessException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Class<?> wrap(Class<?> type) {
        return WRAPPER_TYPES.containsKey(type) ? WRAPPER_TYPES.get(type) : type;
    }

    private static void initConverters() {
        Method[] methods = FieldParser.class.getDeclaredMethods();
        Arrays.stream(methods).forEach(method -> {
            if (method.getParameterTypes().length == 1) {
                // Converter should accept 1 argument. This skips the convert() method.
                CONVERTERS.put(method.getParameterTypes()[0].getName() + "_" + method.getReturnType().getName(), method);
            }
        });
    }

    private static void initWrappers() {
        WRAPPER_TYPES.put(int.class, Integer.class);
        WRAPPER_TYPES.put(float.class, Float.class);
        WRAPPER_TYPES.put(double.class, Double.class);
        WRAPPER_TYPES.put(long.class, Long.class);
        WRAPPER_TYPES.put(boolean.class, Boolean.class);
    }

    /**
     * ** --- Converters --- ***
     */
    public static Integer stringToInteger(String val) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Long stringToLong(String val) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Double stringToDouble(String val) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Float stringToFloat(String val) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> List<T> stringToList(String val, Class<T> type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Set<T> stringToSet(String val, Class<T> type) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static <K, V> Map<K, V> stringToMap(String strValue, Class<K> keyType, Class<V> valueType) {
        if (strValue == null) {
            return null;
        }
        String[] tokens = trim(strValue).split(",");
        Map<K, V> map = new HashMap<>();
        for (String token : tokens) {
            String[] keyValue = trim(token).split("=", 2);
            checkArgument(keyValue.length == 2, strValue + " map-value is not in correct format key1=value,key2=value2");
            map.put(convert(trim(keyValue[0]), keyType), convert(trim(keyValue[1]), valueType));
        }
        return map;
    }

    private static String trim(String val) {
        requireNonNull(val);
        return val.trim();
    }

    public static String integerToString(Integer value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Converts Boolean to String.
     *
     * @param value
     *            The Boolean to be converted.
     * @return The converted String value.
     */
    public static String booleanToString(Boolean value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Boolean stringToBoolean(String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
    // implement more converter methods here.
}
