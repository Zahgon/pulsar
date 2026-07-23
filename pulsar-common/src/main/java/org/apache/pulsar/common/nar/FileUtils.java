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
/**
 * This class was adapted from NiFi NAR Utils
 * https://github.com/apache/nifi/tree/master/nifi-nar-bundles/nifi-framework-bundle/nifi-framework/nifi-nar-utils
 */
package org.apache.pulsar.common.nar;

import java.io.File;
import java.io.FileInputStream;
import java.io.FilenameFilter;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Collection;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;

/**
 * A utility class containing a few useful static methods to do typical IO
 * operations.
 */
@Slf4j
public class FileUtils {

    public static final long MILLIS_BETWEEN_ATTEMPTS = 50L;

    public static byte[] calculateMd5sum(final File file) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void ensureDirectoryExistAndCanReadAndWrite(final File dir) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void ensureDirectoryExistAndCanRead(final File dir) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean deleteFile(final File file, final Logger logger) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean deleteFile(final File file, final Logger logger, final int attempts) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void deleteFilesInDirectory(final File directory, final FilenameFilter filter, final Logger logger) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void deleteFilesInDirectory(final File directory, final FilenameFilter filter, final Logger logger, final boolean recurse) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void deleteFilesInDirectory(final File directory, final FilenameFilter filter, final Logger logger, final boolean recurse, final boolean deleteEmptyDirectories) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void deleteFiles(final Collection<File> files, final boolean recurse) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void deleteFile(final File file, final boolean recurse) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void sleepQuietly(final long millis) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean mayBeANarArchive(File jarFile) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
