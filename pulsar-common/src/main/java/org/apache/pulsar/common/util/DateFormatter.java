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

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

/**
 * Date-time String formatter utility class.
 */
public class DateFormatter {

    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ISO_OFFSET_DATE_TIME.withZone(ZoneId.systemDefault());

    public static String now() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String format(long timestamp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String format(Instant instant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long parse(String datetime) throws DateTimeParseException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private DateFormatter() {
    }
}
