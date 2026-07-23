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
package org.apache.pulsar.functions.utils.functions;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.functions.FunctionDefinition;
import org.apache.pulsar.common.nar.FileUtils;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.zeroturnaround.zip.ZipUtil;

@UtilityClass
@Slf4j
public class FunctionUtils {

    private static final String PULSAR_IO_SERVICE_NAME = "pulsar-io.yaml";

    public static String computeArchiveMd5Hex(Path path) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String calculateMd5Hex(File file) throws IOException {
        return HexFormat.of().formatHex(FileUtils.calculateMd5sum(file));
    }

    public static String getFunctionClass(File narFile) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static FunctionDefinition getFunctionDefinition(File narFile) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> T getPulsarIOServiceConfig(File narFile, Class<T> valueType) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getFunctionClass(NarClassLoader narClassLoader) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static FunctionDefinition getFunctionDefinition(NarClassLoader narClassLoader) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> T getPulsarIOServiceConfig(NarClassLoader narClassLoader, Class<T> valueType) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Map<String, FunctionArchive> searchForFunctions(String functionsDirectory, String narExtractionDirectory, boolean enableClassloading) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ReloadFunctionsResult reloadFunctions(Map<String, FunctionArchive> previous, String functionsDirectory, String narExtractionDirectory, boolean enableClassloading) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
