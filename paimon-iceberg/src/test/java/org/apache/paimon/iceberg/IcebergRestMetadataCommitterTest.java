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

package org.apache.paimon.iceberg;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot.CommitKind;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.iceberg.metadata.IcebergDataField;
import org.apache.paimon.iceberg.metadata.IcebergMetadata;
import org.apache.paimon.iceberg.metadata.IcebergPartitionField;
import org.apache.paimon.iceberg.metadata.IcebergPartitionSpec;
import org.apache.paimon.iceberg.metadata.IcebergSchema;
import org.apache.paimon.iceberg.metadata.IcebergSnapshot;
import org.apache.paimon.iceberg.metadata.IcebergSnapshotSummary;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CommonTestUtils;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.io.ByteStreams;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTCatalogServer;
import org.apache.iceberg.rest.RESTServerExtension;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.ObjLongConsumer;
import java.util.stream.Collectors;

import static org.apache.paimon.iceberg.IcebergCommitCallback.catalogTableMetadataPath;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/** Test for {@link IcebergRestMetadataCommitter}. */
public class IcebergRestMetadataCommitterTest {

    @RegisterExtension
    private static final RESTServerExtension REST_SERVER_EXTENSION =
            new RESTServerExtension(
                    Map.of(
                            RESTCatalogServer.REST_PORT,
                            RESTServerExtension.FREE_PORT,
                            CatalogProperties.CLIENT_POOL_SIZE,
                            "1",
                            CatalogProperties.CATALOG_IMPL,
                            HadoopCatalog.class.getName()));

    @TempDir public java.nio.file.Path tempDir;

    protected static RESTCatalog restCatalog;

    private static final String INPUT_MIN = "dd.rcii.input-min-ms";

    @BeforeEach
    public void setUp() {
        restCatalog = REST_SERVER_EXTENSION.client();
    }

    @Test
    public void testUnPartitionedPrimaryKeyTable() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.STRING(), DataTypes.INT(), DataTypes.BIGINT()
                        },
                        new String[] {"k1", "k2", "v1", "v2"});

        int numRounds = 20;
        int numRecords = 1000;
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<List<TestRecord>> testRecords = new ArrayList<>();
        List<List<String>> expected = new ArrayList<>();
        Map<String, String> expectedMap = new LinkedHashMap<>();
        for (int r = 0; r < numRounds; r++) {
            List<TestRecord> round = new ArrayList<>();
            for (int i = 0; i < numRecords; i++) {
                int k1 = random.nextInt(0, 100);
                String k2 = String.valueOf(random.nextInt(1000, 1010));
                int v1 = random.nextInt();
                long v2 = random.nextLong();
                round.add(
                        new TestRecord(
                                BinaryRow.EMPTY_ROW,
                                GenericRow.of(k1, BinaryString.fromString(k2), v1, v2)));
                expectedMap.put(String.format("%d, %s", k1, k2), String.format("%d, %d", v1, v2));
            }
            testRecords.add(round);
            expected.add(
                    expectedMap.entrySet().stream()
                            .map(e -> String.format("Record(%s, %s)", e.getKey(), e.getValue()))
                            .collect(Collectors.toList()));
        }

        runCompatibilityTest(
                rowType,
                Collections.emptyList(),
                Arrays.asList("k1", "k2"),
                testRecords,
                expected,
                Record::toString);

        PartitionSpec expectedPartitionSpec = PartitionSpec.builderFor(new Schema()).build();
        runPartitionSpecCompatibilityTest(expectedPartitionSpec);
    }

    @Test
    public void testPartitionedPrimaryKeyTable() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(),
                            DataTypes.STRING(),
                            DataTypes.STRING(),
                            DataTypes.INT(),
                            DataTypes.BIGINT()
                        },
                        new String[] {"pt1", "pt2", "k", "v1", "v2"});

        BiFunction<Integer, String, BinaryRow> binaryRow =
                (pt1, pt2) -> {
                    BinaryRow b = new BinaryRow(2);
                    BinaryRowWriter writer = new BinaryRowWriter(b);
                    writer.writeInt(0, pt1);
                    writer.writeString(1, BinaryString.fromString(pt2));
                    writer.complete();
                    return b;
                };

        int numRounds = 20;
        int numRecords = 500;
        ThreadLocalRandom random = ThreadLocalRandom.current();
        boolean samePartitionEachRound = random.nextBoolean();

        List<List<TestRecord>> testRecords = new ArrayList<>();
        List<List<String>> expected = new ArrayList<>();
        Map<String, String> expectedMap = new LinkedHashMap<>();
        for (int r = 0; r < numRounds; r++) {
            List<TestRecord> round = new ArrayList<>();
            for (int i = 0; i < numRecords; i++) {
                int pt1 = (random.nextInt(0, samePartitionEachRound ? 1 : 2) + r) % 3;
                String pt2 = String.valueOf(random.nextInt(10, 12));
                String k = String.valueOf(random.nextInt(0, 100));
                int v1 = random.nextInt();
                long v2 = random.nextLong();
                round.add(
                        new TestRecord(
                                binaryRow.apply(pt1, pt2),
                                GenericRow.of(
                                        pt1,
                                        BinaryString.fromString(pt2),
                                        BinaryString.fromString(k),
                                        v1,
                                        v2)));
                expectedMap.put(
                        String.format("%d, %s, %s", pt1, pt2, k), String.format("%d, %d", v1, v2));
            }
            testRecords.add(round);
            expected.add(
                    expectedMap.entrySet().stream()
                            .map(e -> String.format("Record(%s, %s)", e.getKey(), e.getValue()))
                            .collect(Collectors.toList()));
        }

        runCompatibilityTest(
                rowType,
                Arrays.asList("pt1", "pt2"),
                Arrays.asList("pt1", "pt2", "k"),
                testRecords,
                expected,
                Record::toString);

        PartitionSpec expectedPartitionSpec = PartitionSpec.builderFor(new Schema()).build();
        runPartitionSpecCompatibilityTest(expectedPartitionSpec);
    }

    @Test
    public void testPartitionedPrimaryKeyTableWithNonZeroFieldId() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.STRING(),
                            DataTypes.INT(),
                            DataTypes.STRING(),
                            DataTypes.INT(),
                            DataTypes.BIGINT()
                        },
                        new String[] {
                            "k", "pt1", "pt2", "v1", "v2"
                        }); // partition starts from fieldId 1

        BiFunction<Integer, String, BinaryRow> binaryRow =
                (pt1, pt2) -> {
                    BinaryRow b = new BinaryRow(2);
                    BinaryRowWriter writer = new BinaryRowWriter(b);
                    writer.writeInt(0, pt1);
                    writer.writeString(1, BinaryString.fromString(pt2));
                    writer.complete();
                    return b;
                };

        int numRounds = 20;
        int numRecords = 500;
        ThreadLocalRandom random = ThreadLocalRandom.current();
        boolean samePartitionEachRound = random.nextBoolean();

        List<List<TestRecord>> testRecords = new ArrayList<>();
        List<List<String>> expected = new ArrayList<>();
        Map<String, String> expectedMap = new LinkedHashMap<>();
        for (int r = 0; r < numRounds; r++) {
            List<TestRecord> round = new ArrayList<>();
            for (int i = 0; i < numRecords; i++) {
                int pt1 = (random.nextInt(0, samePartitionEachRound ? 1 : 2) + r) % 3;
                String pt2 = String.valueOf(random.nextInt(10, 12));
                String k = String.valueOf(random.nextInt(0, 100));
                int v1 = random.nextInt();
                long v2 = random.nextLong();
                round.add(
                        new TestRecord(
                                binaryRow.apply(pt1, pt2),
                                GenericRow.of(
                                        BinaryString.fromString(k),
                                        pt1,
                                        BinaryString.fromString(pt2),
                                        v1,
                                        v2)));
                expectedMap.put(
                        String.format("%s, %d, %s", k, pt1, pt2), String.format("%d, %d", v1, v2));
            }
            testRecords.add(round);
            expected.add(
                    expectedMap.entrySet().stream()
                            .map(e -> String.format("Record(%s, %s)", e.getKey(), e.getValue()))
                            .sorted()
                            .collect(Collectors.toList()));
        }

        runCompatibilityTest(
                rowType,
                Arrays.asList("pt1", "pt2"),
                Arrays.asList("k", "pt1", "pt2"),
                testRecords,
                expected,
                Record::toString);

        PartitionSpec expectedPartitionSpec =
                PartitionSpec.builderFor(
                                new Schema(
                                        NestedField.required(1, "pt1", Types.IntegerType.get()),
                                        NestedField.required(2, "pt2", Types.StringType.get())))
                        .identity("pt1")
                        .identity("pt2")
                        .build();
        runPartitionSpecCompatibilityTest(expectedPartitionSpec);
    }

    private void runCompatibilityTest(
            RowType rowType,
            List<String> partitionKeys,
            List<String> primaryKeys,
            List<List<TestRecord>> testRecords,
            List<List<String>> expected,
            Function<Record, String> icebergRecordToString)
            throws Exception {
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        partitionKeys,
                        primaryKeys,
                        primaryKeys.isEmpty() ? -1 : 2,
                        randomFormat(),
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        for (int r = 0; r < testRecords.size(); r++) {
            List<TestRecord> round = testRecords.get(r);
            for (TestRecord testRecord : round) {
                write.write(testRecord.record);
            }

            if (!primaryKeys.isEmpty()) {
                for (BinaryRow partition :
                        round.stream().map(t -> t.partition).collect(Collectors.toSet())) {
                    for (int b = 0; b < 2; b++) {
                        write.compact(partition, b, true);
                    }
                }
            }
            commit.commit(r, write.prepareCommit(true, r));

            assertThat(
                            getIcebergResult(
                                    icebergTable -> IcebergGenerics.read(icebergTable).build(),
                                    icebergRecordToString))
                    .hasSameElementsAs(expected.get(r));
        }

        write.close();
        commit.close();
    }

    private void runPartitionSpecCompatibilityTest(PartitionSpec expectedSpec) {
        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        PartitionSpec spec = icebergTable.spec();
        assertThat(spec).isEqualTo(expectedSpec);
    }

    @Test
    public void testSchemaAndPropertiesChange() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        randomFormat(),
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));
        assertThat(getIcebergResult()).containsExactlyInAnyOrder("Record(1, 10)", "Record(2, 20)");

        SchemaManager schemaManager = new SchemaManager(table.fileIO(), table.location());
        // change1: add a column
        // change2: change 'metadata.iceberg.delete-after-commit.enabled' to false
        // change3: change 'metadata.iceberg.previous-versions-max' to 10
        schemaManager.commitChanges(
                SchemaChange.addColumn("v2", DataTypes.STRING()),
                SchemaChange.setOption(IcebergOptions.METADATA_DELETE_AFTER_COMMIT.key(), "false"),
                SchemaChange.setOption(IcebergOptions.METADATA_PREVIOUS_VERSIONS_MAX.key(), "10"));
        table = table.copy(table.schemaManager().latest().get());
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 11, BinaryString.fromString("one")));
        write.write(GenericRow.of(3, 30, BinaryString.fromString("three")));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder(
                        "Record(1, 11, one)", "Record(2, 20, null)", "Record(3, 30, three)");

        write.write(GenericRow.of(2, 21, BinaryString.fromString("two")));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder(
                        "Record(1, 11, one)", "Record(2, 21, two)", "Record(3, 30, three)");

        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(5);
        // 1 metadata for createTable + 4 history metadata
        assertThat(((BaseTable) icebergTable).operations().current().previousFiles().size())
                .isEqualTo(5);

        write.close();
        commit.close();
    }

    @Test
    public void testCustomTablePropertiesPassthrough() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        Map<String, String> customOptions = new HashMap<>();
        customOptions.put(IcebergOptions.TABLE_PROPERTIES_PREFIX + "dd.table-color", "blue");
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        customOptions);

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        // Custom property should be set on initial table creation.
        write.write(GenericRow.of(1, 10));
        commit.commit(1, write.prepareCommit(false, 1));
        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(icebergTable.properties()).containsEntry("dd.table-color", "blue");

        // Custom property should persist across a follow-up commit.
        write.write(GenericRow.of(2, 20));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));
        icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(icebergTable.properties()).containsEntry("dd.table-color", "blue");

        write.close();
        commit.close();
    }

    @Test
    public void testCustomTablePropertyCollidingWithReservedKeyIsIgnored() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        Map<String, String> customOptions = new HashMap<>();
        // "format-version" is an Iceberg-reserved property key; Iceberg's TableMetadata
        // rejects it if present in a SetProperties update, so it must be filtered out
        // rather than crashing the commit.
        customOptions.put(IcebergOptions.TABLE_PROPERTIES_PREFIX + "format-version", "99");
        customOptions.put(IcebergOptions.TABLE_PROPERTIES_PREFIX + "dd.table-color", "green");
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        customOptions);

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        commit.commit(1, write.prepareCommit(false, 1));

        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(icebergTable.properties()).containsEntry("dd.table-color", "green");
        assertThat(icebergTable.properties()).doesNotContainKey("format-version");

        write.close();
        commit.close();
    }

    @Test
    public void testCustomTablePropertyCollidingWithManagedKeyIsIgnored() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        Map<String, String> customOptions = new HashMap<>();
        // "write.metadata.previous-versions-max" is a key Paimon itself manages via the dedicated
        // metadata.iceberg.previous-versions-max option; a custom property colliding with it must
        // not override the dedicated option's value.
        customOptions.put(
                IcebergOptions.TABLE_PROPERTIES_PREFIX + "write.metadata.previous-versions-max",
                "99");
        customOptions.put(IcebergOptions.TABLE_PROPERTIES_PREFIX + "dd.table-color", "purple");
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        customOptions);

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        commit.commit(1, write.prepareCommit(false, 1));

        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(icebergTable.properties()).containsEntry("dd.table-color", "purple");
        assertThat(icebergTable.properties())
                .containsEntry("write.metadata.previous-versions-max", "1");

        write.close();
        commit.close();
    }

    @Test
    public void testCustomTablePropertiesSurviveTableRecreate() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        Map<String, String> customOptions = new HashMap<>();
        customOptions.put(IcebergOptions.TABLE_PROPERTIES_PREFIX + "dd.table-color", "blue");
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        customOptions);

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));

        write.write(GenericRow.of(1, 11));
        write.write(GenericRow.of(3, 30));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        // Disable and re-enable Iceberg compatibility, forcing the REST committer down the
        // recreateTable() (drop-and-recreate) path on the next
        // commit, since the base metadata Paimon last wrote is now stale.
        Map<String, String> options = new HashMap<>();
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "disabled");
        table = table.copy(options);
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        write.write(GenericRow.of(4, 40));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));

        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "rest-catalog");
        table = table.copy(options);
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        write.write(GenericRow.of(5, 50));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(4, write.prepareCommit(true, 4));

        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(icebergTable.properties()).containsEntry("dd.table-color", "blue");

        write.close();
        commit.close();
    }

    @Test
    public void testOptionOnlyAlterTableDoesNotCrashIcebergSync() throws Exception {
        // The fix deduplicates schemas in adjustMetadataForRest() and remaps
        // currentSchemaId + snapshot schemaId references to the surviving ID.
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        randomFormat(),
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        // Initial write — establishes schema-0 in Paimon, schema-1 in Iceberg
        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));
        assertThat(getIcebergResult()).containsExactlyInAnyOrder("Record(1, 10)", "Record(2, 20)");

        // Perform 3 option-only schema changes — each increments Paimon schema ID
        // but does NOT change columns, creating the dedup scenario
        SchemaManager schemaManager = new SchemaManager(table.fileIO(), table.location());
        schemaManager.commitChanges(SchemaChange.setOption("my.custom.option.1", "value1"));
        schemaManager.commitChanges(SchemaChange.setOption("my.custom.option.2", "value2"));
        schemaManager.commitChanges(SchemaChange.setOption("my.custom.option.3", "value3"));
        table = table.copy(table.schemaManager().latest().get());
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        // Write more data — this triggers IcebergRestMetadataCommitter with
        // multiple schemas that have identical fields but different IDs.
        // Without the fix, this crashes with "Cannot set current schema to
        // unknown schema: N".
        write.write(GenericRow.of(1, 11));
        write.write(GenericRow.of(3, 30));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        // Verify data is readable through Iceberg
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 20)", "Record(3, 30)");

        // Verify schema dedup happened: Iceberg should have fewer schemas than
        // Paimon (Paimon has 4 schemas: original + 3 option changes; Iceberg
        // should have just 1 unique schema after dedup, plus the empty placeholder)
        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        int icebergSchemaCount = icebergTable.schemas().size();
        int paimonSchemaCount = table.schemaManager().listAllIds().size();
        assertThat(icebergSchemaCount).isLessThan(paimonSchemaCount);

        // Perform another write + commit to verify no drift on subsequent commits
        // (the deduped currentSchemaId should match what Iceberg stored, so we
        // should NOT re-enter the schema update path unnecessarily)
        write.write(GenericRow.of(2, 21));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 21)", "Record(3, 30)");

        write.close();
        commit.close();
    }

    @Test
    public void testSchemaEvolutionWithInterleavedOptionAlter() throws Exception {
        // Verifies correct behaviour across a full schema-evolution cycle:
        //
        //   1. Initial schema: [k, v1, v2]
        //   2. Drop column v2: [k, v1]          — genuine schema change
        //   3. Option-only alter on [k, v1]      — same fields; must be deduped with step 2
        //   4. Re-add column v2 (BIGINT): [k, v1, v2_new] — new field ID; must NOT be
        //      deduped with step 1 even though the column name matches
        //
        // Without the fix, step 3 crashes with "Cannot set current schema to unknown schema: N"
        // and step 4 would expose a renumbering bug where Iceberg assigns sequential IDs
        // (1, 2, 3) while setCurrentSchema references the gap-containing ID (4).
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"k", "v1", "v2"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        randomFormat(),
                        Collections.emptyMap());
        String commitUser = UUID.randomUUID().toString();
        EvolveContext ctx = new EvolveContext(table, commitUser);

        // Step 1: baseline
        ctx.writeAndCommit(
                GenericRow.of(1, 10, BinaryString.fromString("a")),
                GenericRow.of(2, 20, BinaryString.fromString("b")));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 10, a)", "Record(2, 20, b)");

        // Step 2: drop v2 → [k, v1]
        ctx.evolve(SchemaChange.dropColumn("v2"));
        ctx.writeAndCommit(GenericRow.of(1, 11), GenericRow.of(3, 30));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 20)", "Record(3, 30)");

        // Step 3: option-only alter — same fields [k, v1], increments Paimon schema ID
        ctx.evolve(SchemaChange.setOption("my.test.option", "trigger-dedup"));
        ctx.writeAndCommit(GenericRow.of(2, 21));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 21)", "Record(3, 30)");

        // Step 4: re-add v2 as BIGINT — new field ID, distinct from original v2 (STRING)
        ctx.evolve(SchemaChange.addColumn("v2", DataTypes.BIGINT()));
        ctx.writeAndCommit(GenericRow.of(1, 11, 100L), GenericRow.of(4, 40, 400L));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder(
                        "Record(1, 11, 100)",
                        "Record(2, 21, null)",
                        "Record(3, 30, null)",
                        "Record(4, 40, 400)");

        // Final Iceberg schema must reflect [k, v1, v2_new(BIGINT)], not the old v2(STRING)
        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(icebergTable.schema().columns()).hasSize(3);
        assertThat(icebergTable.schema().findField("v2").type().toString()).isEqualTo("long");

        // Paimon has 4 schema versions (0-3); step 3 is a duplicate of step 2 (same fields).
        // Iceberg should have exactly 4 schemas: the empty placeholder (id=0) plus 3 unique
        // field-sets. Without dedup it would have 5 (empty + one-per-Paimon-schema).
        int paimonSchemaCount = ctx.table.schemaManager().listAllIds().size();
        assertThat(paimonSchemaCount).isEqualTo(4);
        assertThat(icebergTable.schemas().size()).isEqualTo(4); // 5 without dedup

        ctx.close();
    }

    @Test
    public void testCatalogKeepsOnlyRequiredSchemas() throws Exception {
        FileStoreTable table = createAppendTable("prune_required", retainThreeSnapshots());
        try (AppendContext ctx = new AppendContext(table)) {
            ctx.commit(GenericRow.of(1, 10));

            // 20 column additions and an option-only change: 21 new Paimon schemas
            List<SchemaChange> changes = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                changes.add(SchemaChange.addColumn("c" + i, DataTypes.INT()));
            }
            changes.add(SchemaChange.setOption("my.option", "x"));
            ctx.evolve(changes.toArray(new SchemaChange[0]));
            ctx.commit(wideRow(2));

            // the intermediate schemas never reach the catalog: placeholder, schema 0, current
            Table icebergTable =
                    restCatalog.loadTable(TableIdentifier.of("mydb", "prune_required"));
            assertThat(icebergTable.schemas()).hasSize(3);
            assertSnapshotSchemasExist(icebergTable);

            // expires snapshot 1, the last user of schema 0
            ctx.commit(wideRow(3));
            ctx.commit(wideRow(4));
            icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "prune_required"));
            List<Long> snapshotIds = new ArrayList<>();
            icebergTable.snapshots().forEach(snapshot -> snapshotIds.add(snapshot.snapshotId()));
            assertThat(snapshotIds).containsExactlyInAnyOrder(2L, 3L, 4L);
            int expectedSchemas = IcebergRestMetadataCommitter.schemaRemovalSupported() ? 2 : 3;
            assertThat(icebergTable.schemas()).hasSize(expectedSchemas);
            assertThat(icebergTable.schemas()).containsKey(0);
            assertThat(icebergTable.schema().columns()).hasSize(22);
            assertSnapshotSchemasExist(icebergTable);
            // field ids 0..21 were assigned, last-column-id never goes below them
            assertThat(((BaseTable) icebergTable).operations().current().lastColumnId())
                    .isGreaterThanOrEqualTo(21);

            // the file written with schema 0 is still read through field ids
            Function<Record, String> toString =
                    r -> r.get(0) + "," + r.get(1) + "," + r.getField("c19");
            assertThat(
                            getIcebergResult(
                                    TableIdentifier.of("mydb", "prune_required"),
                                    t -> IcebergGenerics.read(t).build(),
                                    toString))
                    .containsExactlyInAnyOrder("1,10,null", "2,20,2", "3,30,3", "4,40,4");
            assertThat(
                            getIcebergResult(
                                    TableIdentifier.of("mydb", "prune_required"),
                                    t -> IcebergGenerics.read(t).useSnapshot(2).build(),
                                    toString))
                    .containsExactlyInAnyOrder("1,10,null", "2,20,2");

            // later commits do not add the old schemas back
            ctx.commit(wideRow(5));
            icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "prune_required"));
            assertThat(icebergTable.schemas()).hasSize(expectedSchemas);
            assertSnapshotSchemasExist(icebergTable);
        }
    }

    @Test
    public void testRecreateAddsOnlyRequiredSchemas() throws Exception {
        FileStoreTable table = createAppendTable("prune_recreate", Collections.emptyMap());
        try (AppendContext ctx = new AppendContext(table)) {
            ctx.commit(GenericRow.of(1, 10));
            ctx.commit(GenericRow.of(2, 20));

            // disable Iceberg compatibility while the schema changes ten times
            Map<String, String> options = new HashMap<>();
            options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "disabled");
            ctx.withOptions(options);
            List<SchemaChange> changes = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                changes.add(SchemaChange.addColumn("d" + i, DataTypes.INT()));
            }
            ctx.evolve(changes.toArray(new SchemaChange[0]));
            ctx.commit(row(3, 10));

            // the catalog no longer matches, so the table is recreated
            options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "rest-catalog");
            ctx.withOptions(options);
            ctx.commit(row(4, 10));

            Table icebergTable =
                    restCatalog.loadTable(TableIdentifier.of("mydb", "prune_recreate"));
            assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(4L);
            // the placeholder and the current schema only
            assertThat(icebergTable.schemas()).hasSize(2);
            assertThat(icebergTable.schema().columns()).hasSize(12);
            assertSnapshotSchemasExist(icebergTable);
            assertThat(
                            getIcebergResult(
                                    TableIdentifier.of("mydb", "prune_recreate"),
                                    t -> IcebergGenerics.read(t).build(),
                                    r -> r.get(0) + "," + r.getField("d9")))
                    .containsExactlyInAnyOrder("1,null", "2,null", "3,3", "4,4");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    public void testRejectedSchemaRemovalIsRetriedWithoutIt(boolean badRequest) throws Exception {
        assumeTrue(IcebergRestMetadataCommitter.schemaRemovalSupported());
        try (UpdateRelay relay =
                new UpdateRelay(
                        restCatalog.properties().get(CatalogProperties.URI), "prune_rejected")) {
            Map<String, String> options = new HashMap<>(retainThreeSnapshots());
            options.put(IcebergOptions.REST_CONFIG_PREFIX + CatalogProperties.URI, relay.uri());
            FileStoreTable table = createAppendTable("prune_rejected", options);
            try (AppendContext ctx = new AppendContext(table)) {
                ctx.commit(GenericRow.of(1, 10));
                ctx.evolve(SchemaChange.addColumn("v2", DataTypes.INT()));
                ctx.commit(GenericRow.of(2, 20, 2));
                ctx.commit(GenericRow.of(3, 30, 3));

                // expiring snapshot 1 makes schema 0 removable, and the catalog refuses that
                relay.begin(badRequest ? Reply.REJECT_REMOVE_SCHEMAS : Reply.FAIL_REMOVE_SCHEMAS);
                ctx.commit(GenericRow.of(4, 40, 4));
                assertThat(relay.removeSchemaPosts.get()).isEqualTo(1);
                assertThat(relay.posts).hasSize(2);
                Table icebergTable =
                        restCatalog.loadTable(TableIdentifier.of("mydb", "prune_rejected"));
                assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(4L);
                assertThat(icebergTable.schemas()).hasSize(3);

                // pruning stays off for this committer
                relay.begin(Reply.PASS);
                ctx.commit(GenericRow.of(5, 50, 5));
                assertThat(relay.removeSchemaPosts.get()).isZero();
                assertThat(relay.posts).hasSize(1);
                icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "prune_rejected"));
                assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(5L);
                assertThat(
                                getIcebergResult(
                                        TableIdentifier.of("mydb", "prune_rejected"),
                                        t -> IcebergGenerics.read(t).build(),
                                        Record::toString))
                        .containsExactlyInAnyOrder(
                                "Record(1, 10, null)",
                                "Record(2, 20, 2)",
                                "Record(3, 30, 3)",
                                "Record(4, 40, 4)",
                                "Record(5, 50, 5)");
            }
        } finally {
            RecordingLagReporter.SAMPLES.clear();
        }
    }

    @Test
    public void testPruningCanBeDisabled() throws Exception {
        Map<String, String> options = new HashMap<>(retainThreeSnapshots());
        options.put(IcebergOptions.PRUNE_UNUSED_SCHEMAS.key(), "false");
        FileStoreTable table = createAppendTable("prune_disabled", options);
        try (AppendContext ctx = new AppendContext(table)) {
            ctx.commit(GenericRow.of(1, 10));
            ctx.evolve(SchemaChange.addColumn("v2", DataTypes.INT()));
            for (int i = 2; i <= 5; i++) {
                ctx.commit(GenericRow.of(i, i * 10, i));
            }
            Table icebergTable =
                    restCatalog.loadTable(TableIdentifier.of("mydb", "prune_disabled"));
            // placeholder, the expired snapshot's schema 0 and the current schema
            assertThat(icebergTable.schemas()).hasSize(3);
        }
    }

    @Test
    public void testSchemaIdsFollowCatalogAssignment() {
        IcebergSchema a = paimonSchema(3, 0, 1);
        IcebergSchema b = paimonSchema(7, 0, 1, 2);
        // the catalog holds a as 1 and b as 2, b is current
        TableMetadata target =
                TableMetadataParser.fromJson(
                        IcebergRestMetadataCommitter.adjustMetadataForRest(
                                        paimonMetadata(
                                                Arrays.asList(a, b),
                                                7,
                                                Arrays.asList(snapshot(1, 3), snapshot(2, 7))),
                                        null)
                                .toJson());
        assertThat(target.schemasById().keySet()).containsExactlyInAnyOrder(1, 2);
        assertThat(target.currentSchemaId()).isEqualTo(2);

        // option-only copy of b (8) and a new schema c (9); snapshot 1 expired
        IcebergSchema bCopy = paimonSchema(8, 0, 1, 2);
        IcebergSchema c = paimonSchema(9, 0, 2, 3);
        IcebergMetadata adjusted =
                IcebergRestMetadataCommitter.adjustMetadataForRest(
                        paimonMetadata(
                                Arrays.asList(b, bCopy, c),
                                9,
                                Arrays.asList(snapshot(2, 7), snapshot(3, 8), snapshot(4, 9))),
                        target);

        assertThat(adjusted.schemas()).extracting(IcebergSchema::schemaId).containsExactly(2, 3);
        assertThat(adjusted.currentSchemaId()).isEqualTo(3);
        assertThat(adjusted.snapshots())
                .extracting(IcebergSnapshot::schemaId)
                .containsExactly(2, 2, 3);

        TableMetadata newMetadata = TableMetadataParser.fromJson(adjusted.toJson());
        // a is only used by the expired snapshot 1
        assertThat(IcebergRestMetadataCommitter.unusedSchemaIds(target, newMetadata))
                .containsExactly(1);
    }

    private static IcebergSchema paimonSchema(int schemaId, int... fieldIds) {
        List<IcebergDataField> fields = new ArrayList<>();
        for (int fieldId : fieldIds) {
            fields.add(
                    new IcebergDataField(new DataField(fieldId, "f" + fieldId, DataTypes.INT())));
        }
        return new IcebergSchema(schemaId, fields);
    }

    private static IcebergSnapshot snapshot(long snapshotId, int schemaId) {
        return new IcebergSnapshot(
                snapshotId,
                snapshotId,
                snapshotId == 1 ? null : snapshotId - 1,
                snapshotId,
                IcebergSnapshotSummary.APPEND,
                "file:/tmp/t/metadata/snap-" + snapshotId + ".avro",
                schemaId,
                null,
                null);
    }

    private static IcebergMetadata paimonMetadata(
            List<IcebergSchema> schemas, int currentSchemaId, List<IcebergSnapshot> snapshots) {
        long currentSnapshotId = snapshots.get(snapshots.size() - 1).snapshotId();
        return new IcebergMetadata(
                IcebergMetadata.FORMAT_VERSION_V2,
                UUID.randomUUID().toString(),
                "file:/tmp/t",
                currentSnapshotId,
                3,
                schemas,
                currentSchemaId,
                Collections.singletonList(new IcebergPartitionSpec(Collections.emptyList())),
                IcebergPartitionField.FIRST_FIELD_ID - 1,
                snapshots,
                currentSnapshotId,
                null);
    }

    private static void assertSnapshotSchemasExist(Table icebergTable) {
        icebergTable
                .snapshots()
                .forEach(
                        snapshot ->
                                assertThat(icebergTable.schemas())
                                        .containsKey(snapshot.schemaId()));
    }

    private static Map<String, String> retainThreeSnapshots() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "3");
        options.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "3");
        return options;
    }

    private FileStoreTable createAppendTable(String icebergTable, Map<String, String> options)
            throws Exception {
        options = new HashMap<>(options);
        options.put(IcebergOptions.METASTORE_TABLE.key(), icebergTable);
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        return createPaimonTable(
                rowType, Collections.emptyList(), Collections.emptyList(), -1, "parquet", options);
    }

    private static GenericRow wideRow(int k) {
        return row(k, 20);
    }

    // k, k * 10, then the given number of columns holding k
    private static GenericRow row(int k, int extraColumns) {
        GenericRow row = new GenericRow(2 + extraColumns);
        row.setField(0, k);
        row.setField(1, k * 10);
        for (int i = 0; i < extraColumns; i++) {
            row.setField(2 + i, k);
        }
        return row;
    }

    /** Keeps write and commit of an append table in sync with schema and option changes. */
    private static class AppendContext implements AutoCloseable {
        private final String commitUser = UUID.randomUUID().toString();
        private FileStoreTable table;
        private TableWriteImpl<?> write;
        private TableCommitImpl commit;
        private long seq = 0;

        AppendContext(FileStoreTable table) {
            this.table = table;
            this.write = table.newWrite(commitUser);
            this.commit = table.newCommit(commitUser);
        }

        void evolve(SchemaChange... changes) throws Exception {
            SchemaManager schemaManager = new SchemaManager(table.fileIO(), table.location());
            for (SchemaChange change : changes) {
                schemaManager.commitChanges(change);
            }
            reopen(table.copyWithLatestSchema());
        }

        void withOptions(Map<String, String> options) throws Exception {
            reopen(table.copy(options));
        }

        void commit(GenericRow... rows) throws Exception {
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(++seq, write.prepareCommit(false, seq));
        }

        private void reopen(FileStoreTable newTable) throws Exception {
            close();
            table = newTable;
            write = table.newWrite(commitUser);
            commit = table.newCommit(commitUser);
        }

        @Override
        public void close() throws Exception {
            write.close();
            commit.close();
        }
    }

    /** Helper context that keeps write/commit in sync with table schema evolution. */
    private class EvolveContext implements AutoCloseable {
        FileStoreTable table;
        private final String commitUser;
        private TableWriteImpl<?> write;
        private TableCommitImpl commit;
        private int seq = 0;

        EvolveContext(FileStoreTable table, String commitUser) throws Exception {
            this.table = table;
            this.commitUser = commitUser;
            this.write = table.newWrite(commitUser);
            this.commit = table.newCommit(commitUser);
        }

        void evolve(SchemaChange change) throws Exception {
            new SchemaManager(table.fileIO(), table.location()).commitChanges(change);
            table = table.copy(table.schemaManager().latest().get());
            write.close();
            write = table.newWrite(commitUser);
            commit.close();
            commit = table.newCommit(commitUser);
        }

        void writeAndCommit(GenericRow... rows) throws Exception {
            for (GenericRow row : rows) {
                write.write(row);
            }
            write.compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(++seq, write.prepareCommit(true, seq));
        }

        @Override
        public void close() throws Exception {
            write.close();
            commit.close();
        }
    }

    @Test
    public void testSchemaChangeBeforeSync() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        Map<String, String> options = new HashMap<>();
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "disabled");
        // disable iceberg compatibility
        FileStoreTable table =
                createPaimonTable(
                                rowType,
                                Collections.emptyList(),
                                Collections.singletonList("k"),
                                1,
                                randomFormat(),
                                Collections.emptyMap())
                        .copy(options);

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));

        // schema change
        SchemaManager schemaManager = new SchemaManager(table.fileIO(), table.location());
        schemaManager.commitChanges(SchemaChange.addColumn("v2", DataTypes.STRING()));
        table = table.copyWithLatestSchema();
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 11, BinaryString.fromString("one")));
        write.write(GenericRow.of(3, 30, BinaryString.fromString("three")));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        // enable iceberg compatibility
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "rest-catalog");
        table = table.copy(options);
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        write.write(GenericRow.of(4, 40, BinaryString.fromString("four")));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder(
                        "Record(1, 11, one)",
                        "Record(2, 20, null)",
                        "Record(3, 30, three)",
                        "Record(4, 40, four)");

        write.close();
        commit.close();
    }

    @Test
    public void testIcebergSnapshotExpire() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "3");
        options.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "3");
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        randomFormat(),
                        options);

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(1L);
        FileIO fileIO = table.fileIO();
        IcebergMetadata metadata =
                IcebergMetadata.fromPath(
                        fileIO, new Path(catalogTableMetadataPath(table), "v1.metadata.json"));
        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(metadata.snapshots()).hasSize(1);
        assertThat(metadata.currentSnapshotId()).isEqualTo(1);
        // check table in rest-catalog
        assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(1);
        assertThat(ImmutableList.copyOf(icebergTable.snapshots()).size()).isEqualTo(1);

        write.write(GenericRow.of(1, 11));
        write.write(GenericRow.of(3, 30));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(3L);
        icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        metadata =
                IcebergMetadata.fromPath(
                        fileIO, new Path(catalogTableMetadataPath(table), "v3.metadata.json"));
        assertThat(metadata.snapshots()).hasSize(3);
        assertThat(metadata.currentSnapshotId()).isEqualTo(3);
        // check table in rest-catalog
        assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(3);
        assertThat(ImmutableList.copyOf(icebergTable.snapshots()).size()).isEqualTo(3);

        // Number of snapshots will become 5 with the next commit, however only 3 Iceberg snapshots
        // are kept. So the first 2 Iceberg snapshots will be expired.

        write.write(GenericRow.of(2, 21));
        write.write(GenericRow.of(3, 31));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(5L);
        metadata =
                IcebergMetadata.fromPath(
                        fileIO, new Path(catalogTableMetadataPath(table), "v5.metadata.json"));
        icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(metadata.snapshots()).hasSize(3);
        assertThat(metadata.currentSnapshotId()).isEqualTo(5);
        // check table in rest-catalog
        assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(5);
        assertThat(ImmutableList.copyOf(icebergTable.snapshots()).size()).isEqualTo(3);

        write.close();
        commit.close();

        // The old metadata.json is removed when the new metadata.json is created
        // depending on the old metadata retention configuration.
        assertThat(((BaseTable) icebergTable).operations().current().previousFiles().size())
                .isEqualTo(1);

        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 21)", "Record(3, 31)");
        assertThat(
                        getIcebergResult(
                                t -> IcebergGenerics.read(t).useSnapshot(3).build(),
                                Record::toString))
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 20)", "Record(3, 30)");
        assertThat(
                        getIcebergResult(
                                t -> IcebergGenerics.read(t).useSnapshot(4).build(),
                                Record::toString))
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 20)", "Record(3, 30)");
    }

    @Test
    public void testWithIncorrectBase() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        randomFormat(),
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));

        write.write(GenericRow.of(1, 11));
        write.write(GenericRow.of(3, 30));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 20)", "Record(3, 30)");
        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        // generate 3 metadata files in iceberg table, and current snapshot id is 3
        assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(3);

        // disable iceberg compatibility
        Map<String, String> options = new HashMap<>();
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "disabled");
        table = table.copy(options);
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        write.write(GenericRow.of(4, 40));
        write.write(GenericRow.of(5, 50));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(5L);

        // enable iceberg compatibility
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "rest-catalog");
        table = table.copy(options);
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        write.write(GenericRow.of(6, 60));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(4, write.prepareCommit(true, 4));
        assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(7L);
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder(
                        "Record(1, 11)",
                        "Record(2, 20)",
                        "Record(3, 30)",
                        "Record(4, 40)",
                        "Record(5, 50)",
                        "Record(6, 60)");
        icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(icebergTable.currentSnapshot().snapshotId()).isEqualTo(7);
        assertThat(ImmutableList.copyOf(icebergTable.snapshots()).size()).isEqualTo(2);

        write.write(GenericRow.of(4, 41));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(5, write.prepareCommit(true, 5));
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder(
                        "Record(1, 11)",
                        "Record(2, 20)",
                        "Record(3, 30)",
                        "Record(4, 41)",
                        "Record(5, 50)",
                        "Record(6, 60)");

        write.close();
        commit.close();
    }

    @Test
    public void testWithExistedTableLocation() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(
                IcebergOptions.METADATA_ICEBERG_STORAGE_LOCATION.key(),
                IcebergOptions.StorageLocation.TABLE_LOCATION.toString());
        dynamicOptions.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "table-location");

        FileStoreTable table =
                createPaimonTable(
                                rowType,
                                Collections.emptyList(),
                                Collections.singletonList("k"),
                                1,
                                "avro",
                                Collections.emptyMap())
                        .copy(dynamicOptions);

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));
        assertThat(table.fileIO().exists(new Path(table.location(), "metadata/v1.metadata.json")))
                .isTrue();

        dynamicOptions.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "rest-catalog");
        table = table.copy(dynamicOptions);
        write.close();
        write = table.newWrite(commitUser);
        commit.close();
        commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 11));
        write.write(GenericRow.of(3, 30));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));
        assertThat(table.fileIO().exists(new Path(table.location(), "metadata/v3.metadata.json")))
                .isTrue();
        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 20)", "Record(3, 30)");

        write.close();
        commit.close();
    }

    @Test
    public void testParentSnapshotIdTracking() throws Exception {
        // create and write with paimon client
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        randomFormat(),
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        // First commit - should have null parent snapshot ID
        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));

        FileIO fileIO = table.fileIO();
        IcebergMetadata metadata1 =
                IcebergMetadata.fromPath(
                        fileIO, new Path(catalogTableMetadataPath(table), "v1.metadata.json"));
        assertThat(metadata1.snapshots()).hasSize(1);
        assertThat(metadata1.snapshots().get(0).parentSnapshotId()).isNull();
        assertThat(metadata1.snapshots().get(0).snapshotId()).isEqualTo(1);

        // Second commit - should have parent snapshot ID pointing to first snapshot
        write.write(GenericRow.of(1, 11));
        write.write(GenericRow.of(3, 30));
        commit.commit(2, write.prepareCommit(true, 2));

        IcebergMetadata metadata2 =
                IcebergMetadata.fromPath(
                        fileIO, new Path(catalogTableMetadataPath(table), "v2.metadata.json"));
        assertThat(metadata2.snapshots()).hasSize(2);
        // The last snapshot should have parent pointing to the previous snapshot
        IcebergSnapshot lastSnapshot = metadata2.snapshots().get(metadata2.snapshots().size() - 1);
        assertThat(lastSnapshot.parentSnapshotId()).isEqualTo(1L);
        assertThat(lastSnapshot.snapshotId()).isEqualTo(2);

        // Third commit - should have parent snapshot ID pointing to second snapshot
        write.write(GenericRow.of(2, 21));
        write.write(GenericRow.of(4, 40));
        commit.commit(3, write.prepareCommit(true, 3));

        IcebergMetadata metadata3 =
                IcebergMetadata.fromPath(
                        fileIO, new Path(catalogTableMetadataPath(table), "v3.metadata.json"));
        assertThat(metadata3.snapshots()).hasSize(3);
        // The last snapshot should have parent pointing to the previous snapshot
        IcebergSnapshot lastSnapshot3 = metadata3.snapshots().get(metadata3.snapshots().size() - 1);
        assertThat(lastSnapshot3.parentSnapshotId()).isEqualTo(2L);
        assertThat(lastSnapshot3.snapshotId()).isEqualTo(3);

        write.close();
        commit.close();
    }

    @Test
    public void testCreateDatabaseIsIdempotentUnderRace() throws Exception {
        // Two commits targeting the same namespace can both observe it as missing and both
        // call createNamespace() (the check-then-act race in commitMetadataImpl). The loser
        // must not fail. Here the second createDatabase() hits an already-existing namespace.
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        randomFormat(),
                        Collections.emptyMap());

        IcebergRestMetadataCommitter committer = new IcebergRestMetadataCommitter(table);
        committer.createDatabase();
        committer.createDatabase();
        assertThat(restCatalog.namespaceExists(Namespace.of("mydb"))).isTrue();
    }

    @Test
    public void testToRestLocationNormalisesScheme() {
        // s3a:// and legacy s3n:// are rewritten to s3:// (Glue's REST endpoint only accepts
        // s3://).
        assertThat(IcebergRestMetadataCommitter.toRestLocation("s3a://bucket/db/t"))
                .isEqualTo("s3://bucket/db/t");
        assertThat(IcebergRestMetadataCommitter.toRestLocation("s3n://bucket/db/t"))
                .isEqualTo("s3://bucket/db/t");
        // s3:// and other schemes pass through unchanged; null is preserved.
        assertThat(IcebergRestMetadataCommitter.toRestLocation("s3://bucket/db/t"))
                .isEqualTo("s3://bucket/db/t");
        assertThat(IcebergRestMetadataCommitter.toRestLocation("file:///tmp/db/t"))
                .isEqualTo("file:///tmp/db/t");
        assertThat(IcebergRestMetadataCommitter.toRestLocation(null)).isNull();
    }

    @Test
    public void testUnknownHostIsRetried() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        commit.commit(1, write.prepareCommit(false, 1));

        IcebergRestMetadataCommitter committer = disableUnknownHostRetryDelay(commit);
        AtomicInteger failuresRemaining =
                armNamespaceFailures(
                        committer,
                        2,
                        new RuntimeException(new UnknownHostException("simulated DNS failure")));

        write.write(GenericRow.of(2, 20));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        assertThat(failuresRemaining).hasValue(0);
        assertThat(getIcebergResult()).containsExactlyInAnyOrder("Record(1, 10)", "Record(2, 20)");

        restCatalog.dropTable(TableIdentifier.of("mydb", "t"));
        write.close();
        commit.close();
    }

    @Test
    public void testUnknownHostExhaustionDoesNotCrashAndNextCommitSelfHeals() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        Map<String, String> options = new HashMap<>();
        options.put(IcebergOptions.UNKNOWN_HOST_RETRY_MAX_RETRIES.key(), "1");
        options.put(IcebergOptions.UNKNOWN_HOST_RETRY_INITIAL_DELAY_MILLIS.key(), "7");
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        options);

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        commit.commit(1, write.prepareCommit(false, 1));

        IcebergRestMetadataCommitter committer = disableUnknownHostRetryDelay(commit);
        AtomicInteger failuresRemaining =
                armNamespaceFailures(
                        committer,
                        Integer.MAX_VALUE,
                        new RuntimeException(new UnknownHostException("simulated DNS failure")));

        write.write(GenericRow.of(2, 20));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        assertThat(failuresRemaining.get()).isLessThan(Integer.MAX_VALUE);
        verify(committer, atLeastOnce()).sleepBeforeUnknownHostRetry(7L);
        verify(committer, never()).sleepBeforeUnknownHostRetry(14L);
        assertThat(getIcebergResult()).containsExactly("Record(1, 10)");

        failuresRemaining.set(0);

        write.write(GenericRow.of(3, 30));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));

        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 10)", "Record(2, 20)", "Record(3, 30)");

        restCatalog.dropTable(TableIdentifier.of("mydb", "t"));
        write.close();
        commit.close();
    }

    @Test
    public void testNonDnsCatalogFailureStillCrashesCommit() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        write.write(GenericRow.of(1, 10));
        commit.commit(1, write.prepareCommit(false, 1));

        IcebergRestMetadataCommitter committer = liveMetadataCommitter(commit);
        armNamespaceFailures(committer, 1, new IllegalStateException("simulated catalog failure"));

        write.write(GenericRow.of(2, 20));
        assertThatThrownBy(() -> commit.commit(2, write.prepareCommit(true, 2)))
                .hasRootCauseInstanceOf(IllegalStateException.class);

        restCatalog.dropTable(TableIdentifier.of("mydb", "t"));
        write.close();
        commit.close();
    }

    // -------------------------------------------------------------------------------------
    // CommitStateUnknownException resilience tests (ADPS-878)
    // -------------------------------------------------------------------------------------
    //
    // These tests simulate the Iceberg REST catalog (accessed through DataDog's
    // lakehouse-gateway) returning an ambiguous response (e.g. HTTP 500/timeout) during
    // the commit() call. We reflectively swap the live IcebergRestMetadataCommitter's
    // `restCatalog` field with a Mockito mock that delegates every call to the real
    // RESTCatalog, except that the very next loadTable() call returns a Table whose
    // TableOperations.commit() throws CommitStateUnknownException exactly once - either
    // after actually performing the real commit (the "ambiguous but applied" case) or
    // without performing it at all (the "ambiguous but failed" case). In neither case does
    // the job crash: checkBase() on the next commit attempt self-heals on its own, either by
    // proceeding normally (commit landed) or by dropping and recreating the table (it didn't).

    @Test
    public void testAmbiguousCommitActuallyAppliedDoesNotCrashJob() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        // Round 1: creates the Iceberg table in the REST catalog. This goes through
        // createTable(), not loadTable(), so our injection (armed below) never touches it.
        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));
        assertThat(getIcebergResult()).containsExactlyInAnyOrder("Record(1, 10)", "Record(2, 20)");

        IcebergRestMetadataCommitter committer = liveMetadataCommitter(commit);
        armAmbiguousCommit(committer, /* actuallyApplied= */ true);

        // Round 2: the REST commit call throws CommitStateUnknownException, but the
        // injection performs the real commit first, so the write genuinely applied
        // server-side despite the ambiguous response. commit.commit() must NOT throw and
        // the data must be visible.
        write.write(GenericRow.of(1, 11));
        write.write(GenericRow.of(3, 30));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 20)", "Record(3, 30)");

        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        int snapshotCountAfterAmbiguousCommit =
                ImmutableList.copyOf(icebergTable.snapshots()).size();

        // Round 3: a subsequent, un-instrumented commit must succeed normally, proving
        // checkBase() saw no drift from round 2 and recreateTable() (drop +
        // recreate the whole table) was never triggered.
        write.write(GenericRow.of(2, 21));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));

        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 21)", "Record(3, 30)");

        icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        // The table was never dropped and recreated: snapshot history accumulated across
        // all 3 rounds instead of being reset to a single snapshot.
        assertThat(ImmutableList.copyOf(icebergTable.snapshots()).size())
                .isGreaterThan(snapshotCountAfterAmbiguousCommit);

        write.close();
        commit.close();
    }

    @Test
    public void testAmbiguousCommitActuallyFailedSelfHealsWithoutCrashing() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT()}, new String[] {"k", "v"});
        FileStoreTable table =
                createPaimonTable(
                        rowType,
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        1,
                        "avro",
                        Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser);

        // Round 1: creates the Iceberg table in the REST catalog.
        write.write(GenericRow.of(1, 10));
        write.write(GenericRow.of(2, 20));
        commit.commit(1, write.prepareCommit(false, 1));
        assertThat(getIcebergResult()).containsExactlyInAnyOrder("Record(1, 10)", "Record(2, 20)");

        IcebergRestMetadataCommitter committer = liveMetadataCommitter(commit);
        armAmbiguousCommit(committer, /* actuallyApplied= */ false);

        // Round 2: the REST commit call throws CommitStateUnknownException and the write
        // never reached the server. commit.commit() must NOT throw - we don't crash the job
        // over an ambiguous response we can't resolve here.
        write.write(GenericRow.of(1, 11));
        write.write(GenericRow.of(3, 30));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        // The Iceberg mirror is stale until the next commit self-heals it: the commit never
        // reached the REST catalog, so it still only reflects round 1.
        Table icebergTable = restCatalog.loadTable(TableIdentifier.of("mydb", "t"));
        assertThat(ImmutableList.copyOf(icebergTable.snapshots()).size()).isEqualTo(1);

        // Round 3: a subsequent, un-instrumented commit must succeed and self-heal the drift
        // left by round 2, via checkBase() detecting the gap and dropping/recreating the table
        // with a single snapshot that reflects the full, currently-live file set - including
        // round 2's writes, which Paimon's own core commit already durably applied regardless
        // of the Iceberg mirror having missed it.
        write.write(GenericRow.of(2, 21));
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        commit.commit(3, write.prepareCommit(true, 3));

        assertThat(getIcebergResult())
                .containsExactlyInAnyOrder("Record(1, 11)", "Record(2, 21)", "Record(3, 30)");

        write.close();
        commit.close();
    }

    @Test
    @Timeout(30)
    public void testLagFollowsTheRealUpdatePostRatherThanTheOuterCommit() throws Exception {
        Map<String, String> environment = new HashMap<>(System.getenv());
        TableIdentifier id = TableIdentifier.of("mydb", "iceberg_alias");
        try (UpdateRelay relay =
                new UpdateRelay(restCatalog.properties().get(CatalogProperties.URI), id.name())) {
            CommonTestUtils.setEnv(
                    Collections.singletonMap(
                            "DD_RCII_COMMIT_LAG_REPORTER", RecordingLagReporter.class.getName()),
                    false);
            RowType rowType =
                    RowType.of(
                            new DataType[] {DataTypes.INT(), DataTypes.INT()},
                            new String[] {"k", "v"});
            FileStoreTable table =
                    createPaimonTable(
                            rowType,
                            Collections.emptyList(),
                            Collections.singletonList("k"),
                            1,
                            "avro",
                            Map.of(
                                    IcebergOptions.METASTORE_TABLE.key(),
                                    id.name(),
                                    IcebergOptions.REST_CONFIG_PREFIX + CatalogProperties.URI,
                                    relay.uri(),
                                    IcebergOptions.REST_CONFIG_PREFIX + "header.X-Test-Catalog",
                                    "configured"));
            String commitUser = UUID.randomUUID().toString();
            long historicalMin = 1_780_000_000_321L;
            long lostResponseMin = historicalMin + 600_123L;
            long currentMin = lostResponseMin + 60_017L;
            try (TableWriteImpl<?> write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser).ignoreEmptyCommit(true)) {
                relay.begin(Reply.PASS);
                write.write(GenericRow.of(1, 10));
                write.write(GenericRow.of(2, 20));
                commit.commit(lagManifest(1, historicalMin, write.prepareCommit(false, 1)));
                relay.assertResults(historicalMin, true);

                // A failed POST stays failed even though the outer Paimon commit returns normally.
                relay.begin(Reply.LOSE_SUCCESS);
                write.write(GenericRow.of(3, 30));
                commit.commit(lagManifest(2, lostResponseMin, write.prepareCommit(false, 2)));
                relay.assertResults(lostResponseMin, false);
                assertThat(restCatalog.loadTable(id).currentSnapshot().snapshotId()).isEqualTo(2L);

                // An older input file and current (including overwritten) inputs compact in the
                // same interval. Both phases must use the current interval minimum.
                relay.begin(Reply.PASS);
                write.write(GenericRow.of(1, 11));
                write.write(GenericRow.of(1, 12));
                write.compact(BinaryRow.EMPTY_ROW, 0, true);
                ManifestCommittable combined =
                        lagManifest(3, currentMin, write.prepareCommit(true, 3));
                commit.commit(combined);
                relay.assertResults(currentMin, true, true);
                assertThat(table.snapshotManager().latestSnapshot().commitKind())
                        .isEqualTo(CommitKind.COMPACT);
                assertThat(restCatalog.loadTable(id).currentSnapshot().snapshotId())
                        .isEqualTo(table.snapshotManager().latestSnapshot().id());

                // A replay of the same candidate hits the existing local-JSON fast path. An
                // empty manifest with a stamp also must not create a metric-only request.
                relay.begin(Reply.PASS);
                assertThat(commit.filterAndCommitMultiple(Collections.singletonList(combined)))
                        .isZero();
                commit.commit(lagManifest(4, currentMin - 1, Collections.emptyList()));
                assertThat(relay.posts).isEmpty();
                assertThat(RecordingLagReporter.SAMPLES).isEmpty();

                // An actual update from a legacy/no-input-property manifest is still committed,
                // without borrowing an earlier point or adding a zero sample.
                relay.begin(Reply.PASS);
                write.write(GenericRow.of(4, 40));
                commit.commit(5, write.prepareCommit(false, 5));
                assertThat(relay.posts).hasSize(1);
                assertThat(RecordingLagReporter.SAMPLES).isEmpty();
                org.apache.iceberg.Snapshot lastGood = restCatalog.loadTable(id).currentSnapshot();
                assertThat(lastGood.summary()).doesNotContainKey(INPUT_MIN);

                // This interval accepts no new records. The file pending from the legacy
                // interval still compacts and updates Iceberg, but contributes no input time.
                relay.begin(Reply.PASS);
                write.compact(BinaryRow.EMPTY_ROW, 0, true);
                commit.commit(6, write.prepareCommit(true, 6));
                assertThat(relay.posts).hasSize(1);
                assertThat(RecordingLagReporter.SAMPLES).isEmpty();
                assertThat(table.snapshotManager().latestSnapshot().commitKind())
                        .isEqualTo(CommitKind.COMPACT);
                long lastGoodSnapshotId = restCatalog.loadTable(id).currentSnapshot().snapshotId();
                assertThat(lastGoodSnapshotId)
                        .isEqualTo(table.snapshotManager().latestSnapshot().id());

                relay.begin(Reply.CONFLICT);
                long rejectedMin = currentMin + 1;
                write.write(GenericRow.of(5, 50));
                commit.commit(lagManifest(7, rejectedMin, write.prepareCommit(false, 7)));
                relay.assertResults(rejectedMin, false);
                assertThat(table.snapshotManager().latestSnapshot().commitIdentifier())
                        .isEqualTo(7L);
                assertThat(restCatalog.loadTable(id).currentSnapshot().snapshotId())
                        .isEqualTo(lastGoodSnapshotId);
            }
        } finally {
            CommonTestUtils.setEnv(environment);
            RecordingLagReporter.SAMPLES.clear();
        }
    }

    private static ManifestCommittable lagManifest(
            long commitId, long minimum, List<CommitMessage> messages) {
        ManifestCommittable manifest = new ManifestCommittable(commitId);
        messages.forEach(manifest::addFileCommittable);
        manifest.addProperty(INPUT_MIN, Long.toString(minimum));
        return manifest;
    }

    /** Implements the same job-side interface used by the real Paimon REST committer. */
    public static final class RecordingLagReporter implements ObjLongConsumer<Boolean> {
        private static final List<LagSample> SAMPLES = new CopyOnWriteArrayList<>();

        private final String table;

        public RecordingLagReporter(String namespace, String physicalTable) {
            this.table = namespace + "." + physicalTable;
        }

        @Override
        public void accept(Boolean succeeded, long lag) {
            SAMPLES.add(new LagSample(table, succeeded, lag));
            if (!succeeded) {
                throw new IllegalStateException("Metrics backend unavailable");
            }
        }
    }

    private static final class LagSample {
        private final String table;
        private final boolean succeeded;
        private final long lag;

        private LagSample(String table, boolean succeeded, long lag) {
            this.table = table;
            this.succeeded = succeeded;
            this.lag = lag;
        }
    }

    private enum Reply {
        PASS,
        LOSE_SUCCESS,
        CONFLICT,
        REJECT_REMOVE_SCHEMAS,
        FAIL_REMOVE_SCHEMAS
    }

    private static final class UpdatePost {
        private final int samplesBeforeResponse;
        private final long beforeResponse;
        private final String catalogHeader;

        private UpdatePost(HttpExchange exchange) {
            this.catalogHeader = exchange.getRequestHeaders().getFirst("X-Test-Catalog");
            this.samplesBeforeResponse = RecordingLagReporter.SAMPLES.size();
            this.beforeResponse = System.currentTimeMillis();
        }
    }

    /** Loops the real HTTP client through the existing Hadoop-backed REST server. */
    private static final class UpdateRelay implements AutoCloseable {
        private final HttpServer server;
        private final URI upstreamUri;
        private final String updatePathSuffix;
        private final List<UpdatePost> posts = new CopyOnWriteArrayList<>();
        private final AtomicInteger removeSchemaPosts = new AtomicInteger();
        private volatile Reply reply = Reply.PASS;

        private UpdateRelay(String upstreamUri, String tableName) throws IOException {
            this.upstreamUri = URI.create(upstreamUri);
            this.updatePathSuffix = "/tables/" + tableName;
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", this::handle);
            server.start();
        }

        private String uri() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        private void begin(Reply newReply) {
            posts.clear();
            removeSchemaPosts.set(0);
            RecordingLagReporter.SAMPLES.clear();
            reply = newReply;
        }

        private void assertResults(long inputMin, boolean... expected) {
            long afterCommit = System.currentTimeMillis();
            List<LagSample> samples = RecordingLagReporter.SAMPLES;
            assertThat(posts).hasSize(expected.length);
            assertThat(samples).hasSize(expected.length);
            for (int index = 0; index < expected.length; index++) {
                UpdatePost post = posts.get(index);
                LagSample sample = samples.get(index);
                assertThat(post.catalogHeader).isEqualTo("configured");
                assertThat(post.samplesBeforeResponse).isEqualTo(index);
                assertThat(sample.table).isEqualTo("mydb.t");
                assertThat(sample.succeeded).isEqualTo(expected[index]);
                assertThat(sample.lag + inputMin).isBetween(post.beforeResponse, afterCommit);
            }
        }

        private void handle(HttpExchange exchange) throws IOException {
            HttpURLConnection upstream = null;
            try {
                String method = exchange.getRequestMethod();
                boolean update =
                        method.equals("POST")
                                && exchange.getRequestURI().getPath().endsWith(updatePathSuffix);
                Reply currentReply = reply;
                if (update && currentReply == Reply.CONFLICT) {
                    posts.add(new UpdatePost(exchange));
                    sendError(exchange, 409, "CommitFailedException");
                    return;
                }
                byte[] body = ByteStreams.toByteArray(exchange.getRequestBody());
                if (update && new String(body, StandardCharsets.UTF_8).contains("remove-schemas")) {
                    removeSchemaPosts.incrementAndGet();
                    if (currentReply == Reply.REJECT_REMOVE_SCHEMAS
                            || currentReply == Reply.FAIL_REMOVE_SCHEMAS) {
                        posts.add(new UpdatePost(exchange));
                        if (currentReply == Reply.REJECT_REMOVE_SCHEMAS) {
                            sendError(exchange, 400, "BadRequestException");
                        } else {
                            sendError(exchange, 500, "ServiceFailureException");
                        }
                        return;
                    }
                }
                upstream =
                        (HttpURLConnection)
                                upstreamUri
                                        .resolve(exchange.getRequestURI())
                                        .toURL()
                                        .openConnection();
                upstream.setConnectTimeout(5000);
                upstream.setReadTimeout(5000);
                upstream.setRequestMethod(method);
                if (body.length > 0) {
                    upstream.setDoOutput(true);
                    upstream.setRequestProperty(
                            "Content-Type", exchange.getRequestHeaders().getFirst("Content-Type"));
                    try (OutputStream output = upstream.getOutputStream()) {
                        output.write(body);
                    }
                }
                int status = upstream.getResponseCode();
                if (update) {
                    posts.add(new UpdatePost(exchange));
                    if (currentReply == Reply.LOSE_SUCCESS && status == 200) {
                        sendError(exchange, 500, "ServiceFailureException");
                        return;
                    }
                }
                String contentType = upstream.getContentType();
                if (contentType != null) {
                    exchange.getResponseHeaders().set("Content-Type", contentType);
                }
                if (method.equals("HEAD") || status == 204) {
                    exchange.sendResponseHeaders(status, -1);
                } else {
                    try (InputStream response =
                            status >= 400 ? upstream.getErrorStream() : upstream.getInputStream()) {
                        exchange.sendResponseHeaders(status, response == null ? -1 : 0);
                        if (response != null) {
                            ByteStreams.copy(response, exchange.getResponseBody());
                        }
                    }
                }
            } finally {
                if (upstream != null) {
                    upstream.disconnect();
                }
                exchange.close();
            }
        }

        private static void sendError(HttpExchange exchange, int code, String type)
                throws IOException {
            byte[] body =
                    ("{\"error\":{\"code\":"
                                    + code
                                    + ",\"type\":\""
                                    + type
                                    + "\",\"message\":\"fixture response\"}}")
                            .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(code, body.length);
            exchange.getResponseBody().write(body);
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    /**
     * Reflectively reaches into the {@link TableCommitImpl} to obtain the live {@link
     * IcebergRestMetadataCommitter} instance that will be reused for every subsequent {@code
     * commit.commit(...)} call in the same write session.
     */
    private IcebergRestMetadataCommitter liveMetadataCommitter(TableCommitImpl commit)
            throws Exception {
        Field commitField = TableCommitImpl.class.getDeclaredField("commit");
        commitField.setAccessible(true);
        Object fileStoreCommit = commitField.get(commit);

        Field callbacksField = fileStoreCommit.getClass().getDeclaredField("commitCallbacks");
        callbacksField.setAccessible(true);
        List<?> callbacks = (List<?>) callbacksField.get(fileStoreCommit);

        for (Object callback : callbacks) {
            if (callback instanceof IcebergCommitCallback) {
                Field metadataCommitterField =
                        IcebergCommitCallback.class.getDeclaredField("metadataCommitter");
                metadataCommitterField.setAccessible(true);
                return (IcebergRestMetadataCommitter) metadataCommitterField.get(callback);
            }
        }
        throw new IllegalStateException("IcebergCommitCallback not found among commit callbacks");
    }

    private IcebergRestMetadataCommitter disableUnknownHostRetryDelay(TableCommitImpl commit)
            throws Exception {
        IcebergRestMetadataCommitter committer = spy(liveMetadataCommitter(commit));
        doNothing().when(committer).sleepBeforeUnknownHostRetry(anyLong());

        Field commitField = TableCommitImpl.class.getDeclaredField("commit");
        commitField.setAccessible(true);
        Object fileStoreCommit = commitField.get(commit);

        Field callbacksField = fileStoreCommit.getClass().getDeclaredField("commitCallbacks");
        callbacksField.setAccessible(true);
        List<?> callbacks = (List<?>) callbacksField.get(fileStoreCommit);

        for (Object callback : callbacks) {
            if (callback instanceof IcebergCommitCallback) {
                Field metadataCommitterField =
                        IcebergCommitCallback.class.getDeclaredField("metadataCommitter");
                metadataCommitterField.setAccessible(true);
                metadataCommitterField.set(callback, committer);
                return committer;
            }
        }
        throw new IllegalStateException("IcebergCommitCallback not found among commit callbacks");
    }

    private AtomicInteger armNamespaceFailures(
            IcebergRestMetadataCommitter committer, int failures, RuntimeException failure)
            throws Exception {
        Field restCatalogField = IcebergRestMetadataCommitter.class.getDeclaredField("restCatalog");
        restCatalogField.setAccessible(true);
        RESTCatalog realCatalog = (RESTCatalog) restCatalogField.get(committer);

        AtomicInteger failuresRemaining = new AtomicInteger(failures);
        RESTCatalog catalogMock = mock(RESTCatalog.class, delegatesTo(realCatalog));
        doAnswer(
                        invocation -> {
                            int remaining =
                                    failuresRemaining.getAndUpdate(
                                            value -> value > 0 ? value - 1 : 0);
                            if (remaining > 0) {
                                throw failure;
                            }
                            return realCatalog.namespaceExists(invocation.getArgument(0));
                        })
                .when(catalogMock)
                .namespaceExists(any());
        restCatalogField.set(committer, catalogMock);
        return failuresRemaining;
    }

    /**
     * Replaces {@code committer}'s {@code restCatalog} field with a mock that delegates every call
     * to the real REST catalog, except that the very next {@code loadTable()} call returns a {@link
     * Table} whose {@link TableOperations#commit} throws {@link CommitStateUnknownException}
     * exactly once, simulating an ambiguous response (e.g. HTTP 500/timeout from the
     * lakehouse-gateway).
     *
     * @param actuallyApplied if true, the real commit is performed before throwing (the commit
     *     genuinely succeeded server-side despite the ambiguous response); if false, the real
     *     commit is never attempted (the write never reached / was rejected by the server).
     */
    private void armAmbiguousCommit(IcebergRestMetadataCommitter committer, boolean actuallyApplied)
            throws Exception {
        Field restCatalogField = IcebergRestMetadataCommitter.class.getDeclaredField("restCatalog");
        restCatalogField.setAccessible(true);
        RESTCatalog realCatalog = (RESTCatalog) restCatalogField.get(committer);

        AtomicBoolean armed = new AtomicBoolean(true);
        RESTCatalog catalogMock = mock(RESTCatalog.class, delegatesTo(realCatalog));
        doAnswer(
                        invocation -> {
                            TableIdentifier id = invocation.getArgument(0);
                            Table real = realCatalog.loadTable(id);
                            if (armed.compareAndSet(true, false)) {
                                TableOperations realOps = ((BaseTable) real).operations();
                                TableOperations opsMock =
                                        mock(TableOperations.class, delegatesTo(realOps));
                                doAnswer(
                                                commitInvocation -> {
                                                    if (actuallyApplied) {
                                                        TableMetadata base =
                                                                commitInvocation.getArgument(0);
                                                        TableMetadata updated =
                                                                commitInvocation.getArgument(1);
                                                        realOps.commit(base, updated);
                                                    }
                                                    throw new CommitStateUnknownException(
                                                            new RuntimeException(
                                                                    "Simulated ambiguous REST response "
                                                                            + "(e.g. lakehouse-gateway 500/timeout)"));
                                                })
                                        .when(opsMock)
                                        .commit(any(), any());

                                Field opsField = BaseTable.class.getDeclaredField("ops");
                                opsField.setAccessible(true);
                                opsField.set(real, opsMock);
                            }
                            return real;
                        })
                .when(catalogMock)
                .loadTable(any());

        restCatalogField.set(committer, catalogMock);
    }

    private static class TestRecord {
        private final BinaryRow partition;
        private final GenericRow record;

        private TestRecord(BinaryRow partition, GenericRow record) {
            this.partition = partition;
            this.record = record;
        }
    }

    private FileStoreTable createPaimonTable(
            RowType rowType,
            List<String> partitionKeys,
            List<String> primaryKeys,
            int numBuckets,
            String fileFormat,
            Map<String, String> customOptions)
            throws Exception {
        LocalFileIO fileIO = LocalFileIO.create();
        org.apache.paimon.fs.Path path = new org.apache.paimon.fs.Path(tempDir.toString());

        Options options = new Options(customOptions);
        options.set(CoreOptions.BUCKET, numBuckets);
        options.set(
                IcebergOptions.METADATA_ICEBERG_STORAGE, IcebergOptions.StorageType.REST_CATALOG);
        options.set(CoreOptions.FILE_FORMAT, fileFormat);
        options.set(CoreOptions.TARGET_FILE_SIZE, MemorySize.ofKibiBytes(32));
        options.set(IcebergOptions.COMPACT_MIN_FILE_NUM, 4);
        options.set(IcebergOptions.COMPACT_MIN_FILE_NUM, 8);
        options.set(IcebergOptions.METADATA_DELETE_AFTER_COMMIT, true);
        options.set(IcebergOptions.METADATA_PREVIOUS_VERSIONS_MAX, 1);
        options.set(CoreOptions.MANIFEST_TARGET_FILE_SIZE, MemorySize.ofKibiBytes(8));

        // rest-catalog options
        options.set(
                IcebergOptions.REST_CONFIG_PREFIX + CatalogProperties.URI,
                customOptions.getOrDefault(
                        IcebergOptions.REST_CONFIG_PREFIX + CatalogProperties.URI,
                        restCatalog.properties().get(CatalogProperties.URI)));
        options.set(
                IcebergOptions.REST_CONFIG_PREFIX + CatalogProperties.WAREHOUSE_LOCATION,
                restCatalog.properties().get(CatalogProperties.WAREHOUSE_LOCATION));
        options.set(
                IcebergOptions.REST_CONFIG_PREFIX + CatalogProperties.CLIENT_POOL_SIZE,
                restCatalog.properties().get(CatalogProperties.CLIENT_POOL_SIZE));

        org.apache.paimon.schema.Schema schema =
                new org.apache.paimon.schema.Schema(
                        rowType.getFields(), partitionKeys, primaryKeys, options.toMap(), "");

        try (FileSystemCatalog paimonCatalog = new FileSystemCatalog(fileIO, path)) {
            paimonCatalog.createDatabase("mydb", false);
            Identifier paimonIdentifier = Identifier.create("mydb", "t");
            paimonCatalog.createTable(paimonIdentifier, schema, false);
            return (FileStoreTable) paimonCatalog.getTable(paimonIdentifier);
        }
    }

    private List<String> getIcebergResult() throws Exception {
        return getIcebergResult(
                icebergTable -> IcebergGenerics.read(icebergTable).build(), Record::toString);
    }

    private List<String> getIcebergResult(
            Function<Table, CloseableIterable<Record>> query,
            Function<Record, String> icebergRecordToString)
            throws Exception {
        return getIcebergResult(TableIdentifier.of("mydb", "t"), query, icebergRecordToString);
    }

    private List<String> getIcebergResult(
            TableIdentifier identifier,
            Function<Table, CloseableIterable<Record>> query,
            Function<Record, String> icebergRecordToString)
            throws Exception {
        Table icebergTable = restCatalog.loadTable(identifier);
        CloseableIterable<Record> result = query.apply(icebergTable);
        List<String> actual = new ArrayList<>();
        for (Record record : result) {
            actual.add(icebergRecordToString.apply(record));
        }
        result.close();
        return actual;
    }

    private String randomFormat() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int i = random.nextInt(3);
        String[] formats = new String[] {"orc", "parquet", "avro"};
        return formats[i];
    }
}
