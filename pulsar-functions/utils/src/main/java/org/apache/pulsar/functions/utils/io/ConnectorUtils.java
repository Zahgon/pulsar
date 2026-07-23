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
package org.apache.pulsar.functions.utils.io;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import net.bytebuddy.description.annotation.AnnotationDescription;
import net.bytebuddy.description.annotation.AnnotationValue;
import net.bytebuddy.description.field.FieldDescription;
import net.bytebuddy.description.method.MethodDescription;
import net.bytebuddy.description.type.TypeDefinition;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.io.ConfigFieldDefinition;
import org.apache.pulsar.common.io.ConnectorDefinition;
import org.apache.pulsar.common.nar.FileUtils;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.apache.pulsar.functions.utils.Exceptions;
import org.apache.pulsar.functions.utils.ValidatableFunctionPackage;
import org.apache.pulsar.functions.utils.functions.FunctionUtils;
import org.apache.pulsar.io.core.BatchSource;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.Source;
import org.apache.pulsar.io.core.annotations.FieldDoc;

@UtilityClass
@Slf4j
public class ConnectorUtils {

    public static String computeArchiveMd5Hex(Path path) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String calculateMd5Hex(File file) throws IOException {
        return HexFormat.of().formatHex(FileUtils.calculateMd5sum(file));
    }

    public static String getIOSourceClass(NarClassLoader narClassLoader) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getIOSinkClass(NarClassLoader narClassLoader) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ConnectorDefinition getConnectorDefinition(File narFile) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ConnectorDefinition getConnectorDefinition(NarClassLoader narClassLoader) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static List<ConfigFieldDefinition> getConnectorConfigDefinition(ValidatableFunctionPackage connectorFunctionPackage, String configClassName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static List<FieldDescription> getAllFields(TypeDefinition type) {
        List<FieldDescription> fields = new LinkedList<>();
        fields.addAll(type.getDeclaredFields());
        if (type.getSuperClass() != null) {
            fields.addAll(getAllFields(type.getSuperClass()));
        }
        return fields;
    }

    public static Map<String, Connector> searchForConnectors(String connectorsDirectory, String narExtractionDirectory, boolean enableClassloading) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static ReloadConnectorsResult reloadConnectors(Map<String, Connector> previous, String connectorsDirectory, String narExtractionDirectory, boolean enableClassloading) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
