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
package org.apache.pulsar.config.validation;

import java.util.Map;

/**
 * Helper methods for ConfigValidationAnnotations.
 */
public class ConfigValidationUtils {

    public static NestableFieldValidator fv(final Class cls, final boolean notNull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NestableFieldValidator listFv(Class cls, boolean notNull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NestableFieldValidator listFv(final NestableFieldValidator validator, final boolean notNull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NestableFieldValidator mapFv(Class key, Class val, boolean notNull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NestableFieldValidator mapFv(final NestableFieldValidator key, final NestableFieldValidator val, final boolean notNull) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Declares methods for validating configuration values.
     */
    public interface FieldValidator {

        /**
         * Validates the given field.
         *
         * @param name  the name of the field.
         * @param field The field to be validated.
         * @throws IllegalArgumentException if the field fails validation.
         */
        void validateField(String name, Object field) throws IllegalArgumentException;
    }

    /**
     * Declares a method for validating configuration values that is nestable.
     */
    public abstract static class NestableFieldValidator implements FieldValidator {

        @Override
        public void validateField(String name, Object field) throws IllegalArgumentException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        /**
         * Validates the given field.
         *
         * @param pd    describes the parent wrapping this validator.
         * @param name  the name of the field.
         * @param field The field to be validated.
         * @throws IllegalArgumentException if the field fails validation.
         */
        public abstract void validateField(String pd, String name, Object field) throws IllegalArgumentException;
    }
}
