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
package org.apache.pulsar.broker.authentication.oidc;

import java.util.Arrays;
import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class ConfigUtils {

    private static final Logger log = LoggerFactory.getLogger(ConfigUtils.class);

    static String getConfigValueAsString(ServiceConfiguration conf, String configProp) throws IllegalArgumentException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static String getConfigValueAsString(ServiceConfiguration conf, String configProp, String defaultValue) throws IllegalArgumentException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static Set<String> getConfigValueAsSet(ServiceConfiguration conf, String configProp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String getConfigValueAsStringImpl(ServiceConfiguration conf, String configProp) throws IllegalArgumentException {
        Object value = conf.getProperty(configProp);
        if (value instanceof String) {
            return (String) value;
        } else {
            return null;
        }
    }

    static int getConfigValueAsInt(ServiceConfiguration conf, String configProp, int defaultValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static boolean getConfigValueAsBoolean(ServiceConfiguration conf, String configProp, boolean defaultValue) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
