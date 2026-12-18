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

package org.apache.paimon.flink.sink;

import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.WrappedManifestCommittable;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.testutils.logging.LoggerAuditingExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.event.Level;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_COMMITTER_SKIP_MISSING_TABLES;
import static org.apache.paimon.flink.sink.StoreMultiCommitter.SkippedTableMetrics.SKIPPED_COMMITTABLES;
import static org.apache.paimon.flink.sink.StoreMultiCommitter.SkippedTableMetrics.SKIPPED_TABLES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link StoreMultiCommitter} with {@code sink.committer-skip-missing-tables}. */
class StoreMultiCommitterSkipMissingTablesTest {

    private static final String DATABASE = "test_db";

    @TempDir java.nio.file.Path tempDir;

    @RegisterExtension
    final LoggerAuditingExtension logs =
            new LoggerAuditingExtension(StoreMultiCommitter.class, Level.WARN);

    private final Identifier dropped = Identifier.create(DATABASE, "dropped_table");
    private final Identifier live = Identifier.create(DATABASE, "live_table");

    private String commitUser;
    private Catalog catalog;

    @BeforeEach
    void beforeEach() throws Exception {
        commitUser = UUID.randomUUID().toString();
        catalog = catalogLoader(false).load();
        catalog.createDatabase(DATABASE, true);
        createTable(dropped);
        createTable(live);
    }

    @AfterEach
    void afterEach() throws Exception {
        catalog.close();
    }

    @Test
    void testOptionOffStillFailsOnMissingTable() throws Exception {
        WrappedManifestCommittable committable = committable(1, dropped, live);
        catalog.dropTable(dropped, false);

        try (StoreMultiCommitter committer = committer(false)) {
            assertThatThrownBy(
                            () ->
                                    committer.filterAndCommit(
                                            Collections.singletonList(committable), true, false))
                    .hasMessageContaining(
                            "Failed to get committer for table " + dropped.getFullName());
        }
        try (StoreMultiCommitter committer = committer(false)) {
            assertThatThrownBy(() -> committer.commit(Collections.singletonList(committable)))
                    .hasMessageContaining(
                            "Failed to get committer for table " + dropped.getFullName());
        }
    }

    @Test
    void testFilterAndCommitSkipsDroppedTable() throws Exception {
        WrappedManifestCommittable committable = committable(1, dropped, live);
        catalog.dropTable(dropped, false);

        try (StoreMultiCommitter committer = committer(true)) {
            int committed =
                    committer.filterAndCommit(Collections.singletonList(committable), true, false);
            assertThat(committed).isEqualTo(1);
        }
        assertThat(latestSnapshotId(live)).isEqualTo(1L);
        assertThat(tableExists(dropped)).isFalse();
    }

    @Test
    void testRestoreWithOnlyDroppedTablesDoesNotFail() throws Exception {
        WrappedManifestCommittable committable = committable(1, dropped);
        catalog.dropTable(dropped, false);

        RestoreAndFailCommittableStateManager<WrappedManifestCommittable> stateManager =
                new RestoreAndFailCommittableStateManager<>(
                        WrappedManifestCommittableSerializer::new, true);
        try (StoreMultiCommitter committer = committer(true)) {
            // Nothing was recommitted, so there is no intended failure either.
            assertThat(stateManager.recover(Collections.singletonList(committable), committer))
                    .isZero();
        }
    }

    @Test
    void testCommitSkipsTableDroppedWhileCommitterIsCached() throws Exception {
        try (StoreMultiCommitter committer = committer(true)) {
            committer.commit(Collections.singletonList(committable(1, dropped, live)));
            assertThat(latestSnapshotId(dropped)).isEqualTo(1L);
            assertThat(latestSnapshotId(live)).isEqualTo(1L);

            // The committer keeps a StoreCommitter and its catalog keeps a cached table.
            WrappedManifestCommittable next = committable(2, dropped, live);
            catalog.dropTable(dropped, false);
            committer.commit(Collections.singletonList(next));

            assertThat(latestSnapshotId(live)).isEqualTo(2L);
            assertThat(tableExists(dropped)).isFalse();
            // The commit to the dropped table failed rather than recreating its snapshots.
            assertThat(tempDir.resolve("test_db.db/dropped_table/snapshot")).doesNotExist();

            // The committer of the dropped table is forgotten.
            assertThat(committers(committer)).containsOnlyKeys(live);
            committer.commit(Collections.singletonList(committable(3, live)));
            assertThat(latestSnapshotId(live)).isEqualTo(3L);
            assertThat(tableExists(dropped)).isFalse();
        }
    }

    @Test
    void testFilterAndCommitSkipsTableDroppedWhileCommitterIsCached() throws Exception {
        try (StoreMultiCommitter committer = committer(true)) {
            committer.commit(Collections.singletonList(committable(1, dropped, live)));

            WrappedManifestCommittable next = committable(2, dropped, live);
            catalog.dropTable(dropped, false);
            int committed = committer.filterAndCommit(Collections.singletonList(next), true, false);

            assertThat(committed).isEqualTo(1);
            assertThat(latestSnapshotId(live)).isEqualTo(2L);
            assertThat(tempDir.resolve("test_db.db/dropped_table/snapshot")).doesNotExist();
            assertThat(committers(committer)).containsOnlyKeys(live);
        }
    }

    @Test
    void testForcedEmptyCommitSkipsDroppedTable() throws Exception {
        catalog.alterTable(
                dropped, SchemaChange.setOption("commit.force-create-snapshot", "true"), false);
        try (StoreMultiCommitter committer = committer(true)) {
            committer.commit(Collections.singletonList(committable(1, dropped, live)));
            assertThat(latestSnapshotId(dropped)).isEqualTo(1L);

            // No committables for the dropped table: only the forced empty snapshot touches it.
            WrappedManifestCommittable next = committable(2, live);
            catalog.dropTable(dropped, false);
            committer.commit(Collections.singletonList(next));

            assertThat(latestSnapshotId(live)).isEqualTo(2L);
            assertThat(tableExists(dropped)).isFalse();
            assertThat(tempDir.resolve("test_db.db/dropped_table/snapshot")).doesNotExist();
            assertThat(committers(committer)).containsOnlyKeys(live);
        }
    }

    @Test
    void testRecreatedTableCommitsNormally() throws Exception {
        try (StoreMultiCommitter committer = committer(true)) {
            committer.commit(Collections.singletonList(committable(1, dropped, live)));

            Object stale = committers(committer).get(dropped);

            WrappedManifestCommittable next = committable(2, dropped, live);
            catalog.dropTable(dropped, false);
            committer.commit(Collections.singletonList(next));
            assertThat(tableExists(dropped)).isFalse();

            createTable(dropped);
            committer.commit(Collections.singletonList(committable(3, dropped, live)));
            assertThat(latestSnapshotId(dropped)).isEqualTo(1L);
            assertThat(latestSnapshotId(live)).isEqualTo(3L);
            // A fresh committer is used for the recreated table.
            assertThat(committers(committer).get(dropped)).isNotNull().isNotSameAs(stale);
        }
    }

    @Test
    void testRealCommitFailureOnExistingTablePropagates() throws Exception {
        WrappedManifestCommittable broken = new WrappedManifestCommittable(1, 1);
        broken.computeCommittableIfAbsent(live, 1, 1).addFileCommittable(deletingMissingFile(live));

        try (StoreMultiCommitter committer = committer(true)) {
            assertThatThrownBy(() -> committer.commit(Collections.singletonList(broken)))
                    .hasMessageContaining("File deletion conflicts detected");
        }
        // The table still exists and was not mistaken for a dropped one.
        assertThat(tableExists(live)).isTrue();
    }

    @Test
    void testRealRecoveryFailureOnExistingTablePropagates() throws Exception {
        WrappedManifestCommittable committable = committable(1, live);
        FileStoreTable table = table(live);
        for (CommitMessage message :
                committable.manifestCommittables().get(live).fileCommittables()) {
            for (DataFileMeta file : ((CommitMessageImpl) message).newFilesIncrement().newFiles()) {
                Path path = new Path(table.location(), "bucket-0/" + file.fileName());
                assertThat(table.fileIO().delete(path, false)).isTrue();
            }
        }

        try (StoreMultiCommitter committer = committer(true)) {
            assertThatThrownBy(
                            () ->
                                    committer.filterAndCommit(
                                            Collections.singletonList(committable), true, false))
                    .hasMessageContaining("have been deleted");
        }
        assertThat(latestSnapshotId(live)).isNull();
    }

    @Test
    void testTelemetryForTableMissingOnRecovery() throws Exception {
        WrappedManifestCommittable committable = committable(1, dropped, live);
        catalog.dropTable(dropped, false);

        RecordingMetricGroup metrics = new RecordingMetricGroup();
        try (StoreMultiCommitter committer = committer(true, metrics)) {
            committer.filterAndCommit(Collections.singletonList(committable), true, false);
        }
        assertThat(metrics.count(SKIPPED_TABLES)).isEqualTo(1);
        assertThat(metrics.count(SKIPPED_COMMITTABLES)).isEqualTo(1);
        assertThat(skipLogs()).hasSize(1);
        assertThat(skipLogs().get(0))
                .contains(dropped.getFullName())
                .contains("path=filterAndCommit-recovery")
                .contains("checkpoints=[1]")
                .contains("manifestCommittables=1")
                .contains("fileCommittables=1")
                .contains("cause=table not found in catalog");
    }

    @Test
    void testTelemetryForTableDroppedDuringCommit() throws Exception {
        catalog.alterTable(
                dropped, SchemaChange.setOption("commit.force-create-snapshot", "true"), false);
        RecordingMetricGroup metrics = new RecordingMetricGroup();
        try (StoreMultiCommitter committer = committer(true, metrics)) {
            committer.commit(Collections.singletonList(committable(1, dropped, live)));

            WrappedManifestCommittable next = committable(2, dropped, live);
            catalog.dropTable(dropped, false);
            committer.commit(Collections.singletonList(next));

            // No committables for the dropped table: only the forced empty snapshot touches it.
            createTable(dropped);
            catalog.alterTable(
                    dropped, SchemaChange.setOption("commit.force-create-snapshot", "true"), false);
            committer.commit(Collections.singletonList(committable(3, dropped, live)));
            catalog.dropTable(dropped, false);
            committer.commit(Collections.singletonList(committable(4, live)));
        }
        assertThat(metrics.count(SKIPPED_TABLES)).isEqualTo(2);
        assertThat(metrics.count(SKIPPED_COMMITTABLES)).isEqualTo(2);
        List<String> messages = skipLogs();
        assertThat(messages).hasSize(2);
        assertThat(messages.get(0))
                .contains(dropped.getFullName())
                .contains("path=commit")
                .contains("checkpoints=[2]")
                .contains("fileCommittables=1")
                .contains("cause=java.");
        assertThat(messages.get(1))
                .contains(dropped.getFullName())
                .contains("path=forced-empty-snapshot")
                .contains("checkpoints=[4]")
                .contains("fileCommittables=0")
                .contains("cause=java.");
    }

    @Test
    void testCommittersSharingMetricGroupShareCounters() throws Exception {
        WrappedManifestCommittable committable = committable(1, dropped);
        catalog.dropTable(dropped, false);

        RecordingMetricGroup metrics = new RecordingMetricGroup();
        try (StoreMultiCommitter first = committer(true, metrics);
                StoreMultiCommitter second = committer(true, metrics)) {
            first.commit(Collections.singletonList(committable));
            second.filterAndCommit(Collections.singletonList(committable), true, false);
        }
        assertThat(metrics.count(SKIPPED_TABLES)).isEqualTo(2);
        assertThat(metrics.count(SKIPPED_COMMITTABLES)).isEqualTo(2);
    }

    @Test
    void testNoCountersWhenOptionOff() throws Exception {
        RecordingMetricGroup metrics = new RecordingMetricGroup();
        try (StoreMultiCommitter committer = committer(false, metrics)) {
            committer.commit(Collections.singletonList(committable(1, live)));
        }
        assertThat(metrics.counters).isEmpty();
        assertThat(skipLogs()).isEmpty();
    }

    // ------------------------------------------------------------------------

    private StoreMultiCommitter committer(boolean skipMissingTables) {
        return committer(skipMissingTables, null);
    }

    private StoreMultiCommitter committer(boolean skipMissingTables, MetricGroup metricGroup) {
        CatalogLoader inner = catalogLoader(skipMissingTables);
        CatalogLoader loader = () -> new PlainDelegateCatalog(inner);
        StoreMultiCommitter committer =
                new StoreMultiCommitter(
                        loader,
                        Committer.createContext(commitUser, metricGroup, true, false, null, 1, 0),
                        false,
                        Collections.emptyMap(),
                        null,
                        false,
                        null);
        // The cache sits below a plain delegate, which does not invalidate anything itself.
        Catalog loaded = loader.load();
        assertThat(loaded).isInstanceOf(PlainDelegateCatalog.class);
        assertThat(((DelegateCatalog) loaded).wrapped()).isInstanceOf(CachingCatalog.class);
        return committer;
    }

    private CatalogLoader catalogLoader(boolean skipMissingTables) {
        Options options = new Options();
        options.set(CatalogOptions.WAREHOUSE, tempDir.toString());
        options.set(SINK_COMMITTER_SKIP_MISSING_TABLES, skipMissingTables);
        return () -> CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    @SuppressWarnings("unchecked")
    private static Map<Identifier, ?> committers(StoreMultiCommitter committer) throws Exception {
        Field field = StoreMultiCommitter.class.getDeclaredField("tableCommitters");
        field.setAccessible(true);
        return (Map<Identifier, ?>) field.get(committer);
    }

    private List<String> skipLogs() {
        List<String> messages = new ArrayList<>();
        for (String message : logs.getMessages()) {
            if (message.startsWith("Skipping committables for missing table")) {
                messages.add(message);
            }
        }
        return messages;
    }

    /** Keeps registered counters and fails on a duplicate name, which Flink would not report. */
    private static class RecordingMetricGroup extends UnregisteredMetricsGroup {

        private final Map<String, Counter> counters = new HashMap<>();

        @Override
        public Counter counter(String name) {
            return counter(name, new SimpleCounter());
        }

        @Override
        public <C extends Counter> C counter(String name, C counter) {
            assertThat(counters).doesNotContainKey(name);
            counters.put(name, counter);
            return counter;
        }

        private long count(String name) {
            return counters.get(name).getCount();
        }
    }

    /** A delegate that does not override {@link Catalog#invalidateTable}. */
    private static class PlainDelegateCatalog extends DelegateCatalog {

        private final CatalogLoader loader;

        private PlainDelegateCatalog(CatalogLoader loader) {
            super(loader.load());
            this.loader = loader;
        }

        @Override
        public CatalogLoader catalogLoader() {
            return loader;
        }
    }

    private void createTable(Identifier identifier) throws Exception {
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.BIGINT())
                        .option("bucket", "-1")
                        .build(),
                false);
    }

    private FileStoreTable table(Identifier identifier) throws Exception {
        catalog.invalidateTable(identifier);
        return (FileStoreTable) catalog.getTable(identifier);
    }

    private boolean tableExists(Identifier identifier) throws Exception {
        try {
            table(identifier);
            return true;
        } catch (Catalog.TableNotExistException e) {
            return false;
        }
    }

    private Long latestSnapshotId(Identifier identifier) throws Exception {
        return table(identifier).snapshotManager().latestSnapshotId();
    }

    private List<CommitMessage> write(Identifier identifier, long checkpointId) throws Exception {
        try (StreamTableWrite write =
                table(identifier).newStreamWriteBuilder().withCommitUser(commitUser).newWrite()) {
            write.write(GenericRow.of((int) checkpointId, checkpointId));
            return write.prepareCommit(false, checkpointId);
        }
    }

    private WrappedManifestCommittable committable(long checkpointId, Identifier... tables)
            throws Exception {
        WrappedManifestCommittable wrapped = new WrappedManifestCommittable(checkpointId, 1);
        for (Identifier table : tables) {
            for (CommitMessage message : write(table, checkpointId)) {
                wrapped.computeCommittableIfAbsent(table, checkpointId, 1)
                        .addFileCommittable(message);
            }
        }
        return wrapped;
    }

    /** A compaction that deletes a file which was never committed, so the commit must fail. */
    private CommitMessage deletingMissingFile(Identifier identifier) throws Exception {
        CommitMessageImpl written = (CommitMessageImpl) write(identifier, 1).get(0);
        List<DataFileMeta> files = new ArrayList<>(written.newFilesIncrement().newFiles());
        return new CommitMessageImpl(
                written.partition(),
                written.bucket(),
                written.totalBuckets(),
                DataIncrement.emptyIncrement(),
                new CompactIncrement(files, Collections.emptyList(), Collections.emptyList()));
    }
}
