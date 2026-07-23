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
package org.apache.zookeeper.server.admin;

import java.io.InputStream;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.servlet.http.HttpServletResponse;

/**
 * A response from running a {@link Command}.
 */
public class CommandResponse {

    /**
     * The key in the map returned by {@link #toMap()} for the command name.
     */
    public static final String KEY_COMMAND = "command";

    /**
     * The key in the map returned by {@link #toMap()} for the error string.
     */
    public static final String KEY_ERROR = "error";

    private final String command;

    private final String error;

    private final Map<String, Object> data;

    private final Map<String, String> headers;

    private int statusCode;

    private InputStream inputStream;

    /**
     * Creates a new response with no error string.
     *
     * @param command command name
     */
    public CommandResponse(String command) {
        this(command, null, HttpServletResponse.SC_OK);
    }

    /**
     * Creates a new response.
     *
     * @param command    command name
     * @param error      error string (may be null)
     * @param statusCode http status code
     */
    public CommandResponse(String command, String error, int statusCode) {
        this(command, error, statusCode, null);
    }

    /**
     * Creates a new response.
     *
     * @param command     command name
     * @param error       error string (may be null)
     * @param statusCode  http status code
     * @param inputStream inputStream to send out data (may be null)
     */
    public CommandResponse(final String command, final String error, final int statusCode, final InputStream inputStream) {
        this.command = command;
        this.error = error;
        data = new LinkedHashMap<>();
        headers = new HashMap<>();
        this.statusCode = statusCode;
        this.inputStream = inputStream;
    }

    public String getCommand() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getError() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getStatusCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setStatusCode(int statusCode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public InputStream getInputStream() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setInputStream(final InputStream inputStream) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Object put(String key, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void putAll(Map<? extends String, ?> m) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void addHeader(final String name, final String value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, String> getHeaders() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, Object> toMap() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
