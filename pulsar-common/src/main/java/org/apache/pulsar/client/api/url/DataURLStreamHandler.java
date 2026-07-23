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
package org.apache.pulsar.client.api.url;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Extension of the {@code URLStreamHandler} class to handle all stream protocol handlers.
 */
public class DataURLStreamHandler extends URLStreamHandler {

    /**
     * Representation of a communications link between the application and a URL.
     */
    static class DataURLConnection extends URLConnection {

        private boolean parsed = false;

        private String contentType;

        private byte[] data;

        private URI uri;

        private static final Pattern pattern = Pattern.compile("(?<mimeType>[^;,]+)?(;(?<charset>charset=[^;,]+))?(;(?<base64>base64))?,(?<data>.+)", Pattern.DOTALL);

        protected DataURLConnection(URL url) {
            super(url);
            try {
                this.uri = this.url.toURI();
            } catch (URISyntaxException e) {
                this.uri = null;
            }
        }

        @Override
        public void connect() throws IOException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long getContentLengthLong() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String getContentType() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String getContentEncoding() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public InputStream getInputStream() throws IOException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    protected URLConnection openConnection(URL u) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
