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
package org.apache.pulsar.functions.utils.functioncache;

import java.io.IOException;
import java.net.URL;
import java.util.List;

/**
 * A cache manager for caching function code and its dependencies.
 */
public interface FunctionCacheManager extends AutoCloseable {

    /**
     * Returns the function code class loader associated with id.
     *
     * @param fid function id
     * @return class loader which can load the function code.
     */
    ClassLoader getClassLoader(String fid);

    default void registerFunction(String fid, List<String> requiredJarFiles, List<URL> requiredClasspaths) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void registerFunctionInstance(String fid, String eid, List<String> requiredJarFiles, List<URL> requiredClasspaths) throws IOException;

    void registerFunctionInstanceWithArchive(String fid, String eid, String narArchive, String narExtractionDirectory) throws IOException;

    default void unregisterFunction(String fid) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void unregisterFunctionInstance(String fid, String eid);

    /**
     * Close the cache manager to release created class loaders.
     */
    @Override
    void close();
}
