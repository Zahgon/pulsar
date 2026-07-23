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
package org.apache.pulsar.io.jdbc;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.ByteString;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericJsonRecord;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.io.jdbc.JdbcUtils.ColumnId;

/**
 * An abstract Jdbc sink, which interprets input Record in generic record.
 */
@Slf4j
public abstract class BaseJdbcAutoSchemaSink extends JdbcAbstractSink<GenericObject> {

    @Override
    public String generateUpsertQueryStatement() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public List<ColumnId> getColumnsForUpsert() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Handles array value binding for database-specific array types.
     * <p>
     * This method is called when an array value needs to be bound to a PreparedStatement
     * parameter. Implementations should convert the array value to the appropriate
     * database-specific array type and bind it to the statement using the appropriate
     * JDBC method (typically {@code PreparedStatement.setArray()}).
     * </p>
     * <p>
     * The method is invoked automatically by {@link #setColumnValue(PreparedStatement, int, Object, String)}
     * when it detects an array type (specifically {@code org.apache.avro.generic.GenericData$Array}).
     * </p>
     * <p>
     * <strong>Implementation Guidelines:</strong>
     * <ul>
     * <li>Handle null arrays by calling {@code statement.setNull(index, java.sql.Types.ARRAY)}</li>
     * <li>Convert array elements to the appropriate database-specific types</li>
     * <li>Use the targetSqlType parameter to determine the correct array element type</li>
     * <li>Provide descriptive error messages for type mismatches and unsupported types</li>
     * <li>Wrap JDBC exceptions with contextual information</li>
     * </ul>
     * </p>
     * <p>
     * <strong>Example Usage:</strong>
     * <pre>{@code
     * // For PostgreSQL implementation:
     * if (arrayValue == null) {
     *     statement.setNull(index, java.sql.Types.ARRAY);
     *     return;
     * }
     *
     * Object[] elements = convertToObjectArray(arrayValue);
     * String postgresType = mapToPostgresType(targetSqlType);
     * Array pgArray = connection.createArrayOf(postgresType, elements);
     * statement.setArray(index, pgArray);
     * }</pre>
     * </p>
     *
     * @param statement     the PreparedStatement to bind the array value to
     * @param index         the parameter index (1-based) in the PreparedStatement
     * @param arrayValue    the array value to be bound, typically a {@code GenericData.Array} or {@code Object[]}
     * @param targetSqlType the target SQL type name for the array column (e.g., "integer", "text", "_int4")
     * @throws Exception if array conversion or binding fails, including:
     *                   <ul>
     *                   <li>{@code IllegalArgumentException} for unsupported array types or type mismatches</li>
     *                   <li>{@code SQLException} for JDBC array creation or binding failures</li>
     *                   <li>{@code UnsupportedOperationException} for databases that don't support arrays</li>
     *                   </ul>
     * @see #setColumnValue(PreparedStatement, int, Object, String)
     * @see java.sql.PreparedStatement#setArray(int, java.sql.Array)
     * @see java.sql.Connection#createArrayOf(String, Object[])
     */
    protected abstract void handleArrayValue(PreparedStatement statement, int index, Object arrayValue, String targetSqlType) throws Exception;

    @Override
    public void bindValue(PreparedStatement statement, Mutation mutation) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Mutation createMutation(Record<GenericObject> message) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void setColumnNull(PreparedStatement statement, int index, int type) throws Exception {
        if (log.isDebugEnabled()) {
            log.debug("Setting column value to null, statement: {}, index: {}", statement.toString(), index);
        }
        statement.setNull(index, type);
    }

    protected void setColumnValue(PreparedStatement statement, int index, Object value, String targetSqlType) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void setColumnValue(PreparedStatement statement, int index, Object value) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Object getValueFromJsonNode(final JsonNode fn) {
        if (fn == null || fn.isNull()) {
            return null;
        }
        if (fn.isContainerNode()) {
            throw new IllegalArgumentException("Container nodes are not supported, the JSON must contains only " + "first level fields.");
        } else if (fn.isBoolean()) {
            return fn.asBoolean();
        } else if (fn.isFloatingPointNumber()) {
            return fn.asDouble();
        } else if (fn.isBigInteger()) {
            if (fn.canConvertToLong()) {
                return fn.asLong();
            } else {
                return fn.asText();
            }
        } else if (fn.isNumber()) {
            return fn.numberValue();
        } else {
            return fn.asText();
        }
    }

    private static void fillKeyValueSchemaData(org.apache.pulsar.client.api.Schema<GenericObject> schema, GenericObject record, Map<String, Object> data) {
        if (record == null) {
            return;
        }
        switch(schema.getSchemaInfo().getType()) {
            case JSON:
                final JsonNode jsonNode = (JsonNode) record.getNativeObject();
                final Iterator<String> fieldNames = jsonNode.fieldNames();
                while (fieldNames.hasNext()) {
                    String fieldName = fieldNames.next();
                    final JsonNode nodeValue = jsonNode.get(fieldName);
                    data.put(fieldName, getValueFromJsonNode(nodeValue));
                }
                break;
            case AVRO:
                org.apache.avro.generic.GenericRecord avroNode = (org.apache.avro.generic.GenericRecord) record.getNativeObject();
                for (Schema.Field field : avroNode.getSchema().getFields()) {
                    final String fieldName = field.name();
                    data.put(fieldName, convertAvroField(avroNode.get(fieldName), field.schema()));
                }
                break;
            default:
                throw new IllegalArgumentException("unexpected schema type: " + schema.getSchemaInfo().getType() + " with KeyValueSchema");
        }
    }

    @VisibleForTesting
    static Object convertAvroField(Object avroValue, Schema schema) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
