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
package org.apache.pulsar.docs.tools;

import io.swagger.annotations.ApiModelProperty;
import java.io.Serializable;
import java.lang.annotation.Annotation;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.commons.lang3.tuple.Pair;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ScopeType;

@Slf4j
@Command(name = "gen-doc", showDefaultValues = true, scope = ScopeType.INHERIT)
public abstract class BaseGenerateDocumentation implements Callable<Integer> {

    CommandLine commander;

    @Option(names = { "-c", "--class-names" }, description = "List of class names, generate documentation based on the annotations in the Class")
    private List<String> classNames = new ArrayList<>();

    @Option(names = { "-h", "--help" }, usageHelp = true, description = "Show this help.")
    boolean help;

    public BaseGenerateDocumentation() {
        commander = new CommandLine(this);
    }

    @Override
    public Integer call() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean run(String[] args) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected abstract String generateDocumentByClassName(String className) throws Exception;

    protected Predicate<Field> isRequiredApiModel = field -> {
        ApiModelProperty modelProperty = field.getAnnotation(ApiModelProperty.class);
        return modelProperty.required();
    };

    protected Predicate<Field> isOptionalApiModel = field -> {
        ApiModelProperty modelProperty = field.getAnnotation(ApiModelProperty.class);
        return !modelProperty.required();
    };

    private Annotation getFieldContextAnnotation(Field field) {
        for (Annotation annotation : field.getAnnotations()) {
            if (annotation.annotationType().getCanonicalName().equals("org.apache.pulsar.common.configuration.FieldContext")) {
                return annotation;
            }
        }
        return null;
    }

    private static class FieldContextWrapper {

        private final Object fieldContext;

        public FieldContextWrapper(Object fieldContext) {
            this.fieldContext = fieldContext;
        }

        @SneakyThrows
        String doc() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SneakyThrows
        Class type() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SneakyThrows
        boolean required() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SneakyThrows
        boolean deprecated() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SneakyThrows
        boolean dynamic() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SneakyThrows
        String category() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected void writeDocListByFieldContext(List<Pair<Field, FieldContextWrapper>> fieldList, StringBuilder sb, Object obj) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void writeDocListByApiModel(List<Field> fieldList, StringBuilder sb, Object obj) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected static class CategoryComparator implements Comparator<Pair<Field, FieldContextWrapper>>, Serializable {

        @Override
        public int compare(Pair<Field, FieldContextWrapper> o1, Pair<Field, FieldContextWrapper> o2) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    protected String generateDocByFieldContext(String className, String type) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected String generateDocByApiModelProperty(String className, String type) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
