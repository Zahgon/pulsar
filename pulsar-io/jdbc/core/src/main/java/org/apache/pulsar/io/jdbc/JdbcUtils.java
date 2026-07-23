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

import static com.google.common.base.Preconditions.checkState;
import com.google.common.collect.Lists;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.util.Collections;
import java.util.List;
import java.util.StringJoiner;
import java.util.stream.IntStream;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class JdbcUtils {

    @Data(staticConstructor = "of")
    public static class TableId {

        private final String catalogName;

        private final String schemaName;

        private final String tableName;
    }

    @Data(staticConstructor = "of")
    public static class ColumnId {

        private final TableId tableId;

        private final String name;

        // SQL type from java.sql.Types
        private final int type;

        private final String typeName;

        // column position in table
        private final int position;
    }

    @Setter
    @Getter
    @EqualsAndHashCode
    @ToString
    public static class TableDefinition {

        private final TableId tableId;

        private final List<ColumnId> columns;

        private final List<ColumnId> nonKeyColumns;

        private final List<ColumnId> keyColumns;

        private TableDefinition(TableId tableId, List<ColumnId> columns) {
            this(tableId, columns, null, null);
        }

        private TableDefinition(TableId tableId, List<ColumnId> columns, List<ColumnId> nonKeyColumns, List<ColumnId> keyColumns) {
            this.tableId = tableId;
            this.columns = columns;
            this.nonKeyColumns = nonKeyColumns;
            this.keyColumns = keyColumns;
        }

        public static TableDefinition of(TableId tableId, List<ColumnId> columns) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public static TableDefinition of(TableId tableId, List<ColumnId> columns, List<ColumnId> nonKeyColumns, List<ColumnId> keyColumns) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static TableId getTableId(Connection connection, String tableName) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TableDefinition getTableDefinition(Connection connection, TableId tableId, List<String> keyList, List<String> nonKeyList, boolean excludeNonDeclaredFields) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String buildInsertSql(TableDefinition table) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String combationWhere(List<ColumnId> columnIds) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String buildUpdateSql(TableDefinition table) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static StringJoiner buildUpdateSqlSetPart(TableDefinition table) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String buildDeleteSql(TableDefinition table) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
