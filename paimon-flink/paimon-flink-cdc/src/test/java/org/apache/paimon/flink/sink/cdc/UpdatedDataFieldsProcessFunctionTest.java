/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.flink.sink.cdc;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link UpdatedDataFieldsProcessFunction} and {@link
 * MultiTableUpdatedDataFieldsProcessFunction}.
 */
class UpdatedDataFieldsProcessFunctionTest {

    private static final int NEW_COLUMNS = 50;

    // set by the catalog of testConcurrentAddColumnIsRetried to add a column before the alter
    private static final AtomicBoolean ADD_CONFLICTING_COLUMN = new AtomicBoolean(false);

    @TempDir private Path warehouse;

    private final Identifier identifier = Identifier.create("test_db", "test_table");

    private Catalog catalog;
    private SchemaManager schemaManager;

    @BeforeEach
    void before() throws Exception {
        ADD_CONFLICTING_COLUMN.set(false);
        catalog = catalogLoader().load();
        catalog.createDatabase(identifier.getDatabaseName(), true);
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("v", DataTypes.INT())
                        .column("nested", DataTypes.ROW(DataTypes.FIELD(0, "a", DataTypes.INT())))
                        .primaryKey("id")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        schemaManager = new FileSystemSchemaManager(table.fileIO(), table.location());
    }

    @Test
    void testManyChangesProduceOneSchemaVersion() throws Exception {
        long schemaIdBefore = latestSchema().id();

        processSingleTable(wideSchema());

        TableSchema schema = latestSchema();
        assertThat(schema.id()).isEqualTo(schemaIdBefore + 1);
        assertWideSchemaApplied(schema);

        // the same schema again is a no-op
        processSingleTable(wideSchema());
        assertThat(latestSchema().id()).isEqualTo(schemaIdBefore + 1);
    }

    @Test
    void testMultiTableManyChangesProduceOneSchemaVersion() throws Exception {
        long schemaIdBefore = latestSchema().id();

        MultiTableUpdatedDataFieldsProcessFunction function =
                new MultiTableUpdatedDataFieldsProcessFunction(
                        catalogLoader(), TypeMapping.defaultMapping());
        function.open(new Configuration());
        try {
            function.processElement(
                    Tuple2.of(identifier, wideSchema()),
                    null,
                    new ListCollector<>(new ArrayList<>()));
        } finally {
            function.close();
        }

        TableSchema schema = latestSchema();
        assertThat(schema.id()).isEqualTo(schemaIdBefore + 1);
        assertWideSchemaApplied(schema);
    }

    @Test
    void testIgnoredTypeChangeIsSkipped() throws Exception {
        long schemaIdBefore = latestSchema().id();

        // INT -> SMALLINT is ignored, only the new column is added
        processSingleTable(
                CdcSchema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.SMALLINT())
                        .column("c", DataTypes.STRING())
                        .build());

        TableSchema schema = latestSchema();
        assertThat(schema.id()).isEqualTo(schemaIdBefore + 1);
        assertThat(typeOf(schema, "v")).isEqualTo(DataTypes.INT());
        assertThat(typeOf(schema, "c")).isEqualTo(DataTypes.STRING());
    }

    @Test
    void testUnsupportedTypeChangeCommitsNothing() throws Exception {
        long schemaIdBefore = latestSchema().id();

        assertThatThrownBy(
                        () ->
                                processSingleTable(
                                        CdcSchema.newBuilder()
                                                .column("id", DataTypes.INT())
                                                .column("c", DataTypes.STRING())
                                                .column("v", DataTypes.DATE())
                                                .build()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Cannot convert field v");

        assertThat(latestSchema().id()).isEqualTo(schemaIdBefore);
    }

    @Test
    void testConcurrentAddColumnIsRetried() throws Exception {
        long schemaIdBefore = latestSchema().id();
        ADD_CONFLICTING_COLUMN.set(true);

        processSingleTable(wideSchema());

        // one version for the concurrent alter, one for the retried batch
        TableSchema schema = latestSchema();
        assertThat(schema.id()).isEqualTo(schemaIdBefore + 2);
        assertWideSchemaApplied(schema);
    }

    private void processSingleTable(CdcSchema cdcSchema) throws Exception {
        UpdatedDataFieldsProcessFunction function =
                new UpdatedDataFieldsProcessFunction(
                        schemaManager, identifier, catalogLoader(), TypeMapping.defaultMapping());
        function.open(new Configuration());
        try {
            function.processElement(cdcSchema, null, new ListCollector<>(new ArrayList<>()));
        } finally {
            function.close();
        }
    }

    /** Adds {@link #NEW_COLUMNS} top-level and nested columns, widens a type, sets comments. */
    private static CdcSchema wideSchema() {
        List<DataField> nestedFields = new ArrayList<>();
        nestedFields.add(DataTypes.FIELD(0, "a", DataTypes.INT()));
        for (int i = 0; i < NEW_COLUMNS; i++) {
            nestedFields.add(DataTypes.FIELD(i + 1, "n" + i, DataTypes.STRING()));
        }
        CdcSchema.Builder builder =
                CdcSchema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.BIGINT(), "widened")
                        .column("nested", new RowType(nestedFields));
        for (int i = 0; i < NEW_COLUMNS; i++) {
            builder.column("c" + i, DataTypes.STRING());
        }
        return builder.comment("table comment").build();
    }

    private static void assertWideSchemaApplied(TableSchema schema) {
        assertThat(typeOf(schema, "v")).isEqualTo(DataTypes.BIGINT());
        assertThat(schema.fields().stream().filter(f -> f.name().equals("v")))
                .extracting(DataField::description)
                .containsExactly("widened");
        assertThat(((RowType) typeOf(schema, "nested")).getFieldCount()).isEqualTo(NEW_COLUMNS + 1);
        assertThat(schema.fields()).hasSize(3 + NEW_COLUMNS);
        assertThat(schema.comment()).isEqualTo("table comment");
    }

    private static DataType typeOf(TableSchema schema, String name) {
        return schema.fields().stream()
                .filter(f -> f.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing field " + name))
                .type();
    }

    private TableSchema latestSchema() {
        return schemaManager.latest().get();
    }

    private CatalogLoader catalogLoader() {
        String warehousePath = warehouse.toString();
        return () -> {
            Catalog wrapped =
                    CatalogFactory.createCatalog(
                            CatalogContext.create(
                                    new Options().set(CatalogOptions.WAREHOUSE, warehousePath)));
            return new DelegateCatalog(wrapped) {
                @Override
                public CatalogLoader catalogLoader() {
                    return wrapped.catalogLoader();
                }

                @Override
                public void alterTable(
                        Identifier identifier,
                        List<SchemaChange> changes,
                        boolean ignoreIfNotExists)
                        throws TableNotExistException, ColumnAlreadyExistException,
                                ColumnNotExistException {
                    if (ADD_CONFLICTING_COLUMN.compareAndSet(true, false)) {
                        // simulate another writer adding one of the columns concurrently
                        wrapped.alterTable(
                                identifier,
                                SchemaChange.addColumn("c0", DataTypes.STRING()),
                                false);
                    }
                    super.alterTable(identifier, changes, ignoreIfNotExists);
                }
            };
        };
    }
}
