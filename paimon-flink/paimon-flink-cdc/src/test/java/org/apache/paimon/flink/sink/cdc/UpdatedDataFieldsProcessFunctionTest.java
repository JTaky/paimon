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

/** Tests for schema evolution in {@link UpdatedDataFieldsProcessFunctionBase}. */
class UpdatedDataFieldsProcessFunctionTest {

    private static final int NEW_COLUMNS = 20;

    // when set, the catalog adds column c0 right before the next alterTable call
    private static final AtomicBoolean ADD_COLUMN_CONCURRENTLY = new AtomicBoolean(false);

    @TempDir private Path warehouse;

    private final Identifier identifier = Identifier.create("test_db", "test_table");

    private SchemaManager schemaManager;

    @BeforeEach
    void before() throws Exception {
        ADD_COLUMN_CONCURRENTLY.set(false);
        try (Catalog catalog = catalogLoader().load()) {
            catalog.createDatabase(identifier.getDatabaseName(), true);
            catalog.createTable(
                    identifier,
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("v", DataTypes.INT())
                            .column(
                                    "nested",
                                    DataTypes.ROW(DataTypes.FIELD(0, "a", DataTypes.INT())))
                            .primaryKey("id")
                            .build(),
                    false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
            schemaManager = new FileSystemSchemaManager(table.fileIO(), table.location());
        }
    }

    @Test
    void testOneSchemaVersionPerCdcSchema() throws Exception {
        long schemaId = latestSchema().id();

        processSingleTable(wideSchema());
        assertThat(latestSchema().id()).isEqualTo(schemaId + 1);
        assertWideSchemaApplied(latestSchema());

        // applying the same schema again is a no-op
        processSingleTable(wideSchema());
        assertThat(latestSchema().id()).isEqualTo(schemaId + 1);
    }

    @Test
    void testMultiTableOneSchemaVersionPerCdcSchema() throws Exception {
        long schemaId = latestSchema().id();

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

        assertThat(latestSchema().id()).isEqualTo(schemaId + 1);
        assertWideSchemaApplied(latestSchema());
    }

    @Test
    void testConcurrentDuplicateAddColumnIsRetried() throws Exception {
        long schemaId = latestSchema().id();
        ADD_COLUMN_CONCURRENTLY.set(true);

        processSingleTable(wideSchema());

        // one version for the concurrent add, one for the retried batch
        assertThat(latestSchema().id()).isEqualTo(schemaId + 2);
        assertWideSchemaApplied(latestSchema());
    }

    @Test
    void testIncompatibleTypeChangeThrows() throws Exception {
        long schemaId = latestSchema().id();

        assertThatThrownBy(
                        () ->
                                processSingleTable(
                                        CdcSchema.newBuilder()
                                                .column("id", DataTypes.INT())
                                                .column("c", DataTypes.STRING())
                                                .column("v", DataTypes.DATE())
                                                .build()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Cannot convert field v from type INT to DATE of Paimon table "
                                + "test_db.test_table.");
        assertThat(latestSchema().id()).isEqualTo(schemaId);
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

    // adds top-level and nested columns, widens a type and sets comments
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
        assertThat(schema.fields()).hasSize(3 + NEW_COLUMNS);
        DataField v = schema.nameToFieldMap().get("v");
        assertThat(v.type()).isEqualTo(DataTypes.BIGINT());
        assertThat(v.description()).isEqualTo("widened");
        RowType nested = (RowType) schema.nameToFieldMap().get("nested").type();
        assertThat(nested.getFieldCount()).isEqualTo(NEW_COLUMNS + 1);
        assertThat(schema.comment()).isEqualTo("table comment");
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
                    if (ADD_COLUMN_CONCURRENTLY.compareAndSet(true, false)) {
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
