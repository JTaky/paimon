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

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.WrappedManifestCommittable;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.stream.Collectors;

import static org.apache.paimon.flink.FlinkConnectorOptions.SINK_COMMITTER_SKIP_MISSING_TABLES;

/**
 * {@link StoreMultiCommitter} for multiple dynamic store. During the commit process, it will group
 * the WrappedManifestCommittables by their table identifier and use different committers to commit
 * to different tables.
 */
public class StoreMultiCommitter
        implements Committer<MultiTableCommittable, WrappedManifestCommittable> {

    private static final Logger LOG = LoggerFactory.getLogger(StoreMultiCommitter.class);

    // Several committers may share one operator metric group, so they share its counters too.
    private static final Map<MetricGroup, SkippedTableMetrics> SKIPPED_TABLE_METRICS =
            new WeakHashMap<>();

    private final Catalog catalog;
    private final Context context;

    // To make the commit behavior consistent with that of Committer,
    //    StoreMultiCommitter manages multiple committers which are
    //    referenced by table id.
    private final Map<Identifier, StoreCommitter> tableCommitters;

    // Currently, only compact_database job needs to ignore empty commit and set dynamic options
    private final boolean ignoreEmptyCommit;
    private final Map<String, String> dynamicOptions;
    @Nullable private final Map<Identifier, Map<String, String>> dynamicOptionsPerTable;

    private final TableFilter tableFilter;

    // Drop committables of tables that no longer exist instead of failing.
    private final boolean skipMissingTables;
    @Nullable private final SkippedTableMetrics skippedTableMetrics;

    public StoreMultiCommitter(CatalogLoader catalogLoader, Context context) {
        this(catalogLoader, context, false, Collections.emptyMap());
    }

    public StoreMultiCommitter(
            CatalogLoader catalogLoader,
            Context context,
            boolean ignoreEmptyCommit,
            Map<String, String> dynamicOptions) {
        this(catalogLoader, context, ignoreEmptyCommit, dynamicOptions, null, false, null);
    }

    public StoreMultiCommitter(
            CatalogLoader catalogLoader,
            Context context,
            boolean ignoreEmptyCommit,
            Map<String, String> dynamicOptions,
            @Nullable Map<Identifier, Map<String, String>> dynamicOptionsPerTable,
            boolean eagerInit,
            TableFilter tableFilter) {
        this.catalog = catalogLoader.load();
        this.context = context;
        this.ignoreEmptyCommit = ignoreEmptyCommit;
        this.dynamicOptions = dynamicOptions;
        this.dynamicOptionsPerTable = dynamicOptionsPerTable;
        this.tableCommitters = new HashMap<>();
        this.skipMissingTables =
                Options.fromMap(catalog.options()).get(SINK_COMMITTER_SKIP_MISSING_TABLES);
        this.skippedTableMetrics =
                skipMissingTables && context.metricGroup() != null
                        ? SkippedTableMetrics.of(context.metricGroup())
                        : null;

        this.tableFilter = tableFilter;
        int parallelism = context.getParallelism();
        int index = context.getSubtaskIndex();

        if (eagerInit) {
            List<Identifier> tableIds =
                    filterTables().stream()
                            .filter(
                                    identifier ->
                                            MultiTableCommittableChannelComputer.computeChannel(
                                                            identifier.getDatabaseName(),
                                                            identifier.getTableName(),
                                                            parallelism)
                                                    == index)
                            .collect(Collectors.toList());

            tableIds.stream().forEach(this::getStoreCommitter);
        }
    }

    @Override
    public boolean forceCreatingSnapshot() {
        return true;
    }

    @Override
    public WrappedManifestCommittable combine(
            long checkpointId, long watermark, List<MultiTableCommittable> committables) {
        WrappedManifestCommittable wrappedManifestCommittable =
                new WrappedManifestCommittable(checkpointId, watermark);
        return combine(checkpointId, watermark, wrappedManifestCommittable, committables);
    }

    @Override
    public WrappedManifestCommittable combine(
            long checkpointId,
            long watermark,
            WrappedManifestCommittable wrappedManifestCommittable,
            List<MultiTableCommittable> committables) {
        for (MultiTableCommittable committable : committables) {
            Identifier identifier =
                    Identifier.create(committable.getDatabase(), committable.getTable());
            ManifestCommittable manifestCommittable =
                    wrappedManifestCommittable.computeCommittableIfAbsent(
                            identifier, checkpointId, watermark);
            CommitMessage file = committable.commitMessage();
            manifestCommittable.addFileCommittable(file);
        }
        return wrappedManifestCommittable;
    }

    @Override
    public void commit(List<WrappedManifestCommittable> committables)
            throws IOException, InterruptedException {
        if (committables.isEmpty()) {
            return;
        }

        // key by table id
        Map<Identifier, List<ManifestCommittable>> committableMap = groupByTable(committables);
        for (Map.Entry<Identifier, List<ManifestCommittable>> entry : committableMap.entrySet()) {
            if (getStoreCommitter(entry.getKey()) == null) {
                logSkipped(entry.getKey(), "commit", entry.getValue(), null);
            }
        }

        long checkpointId = committables.get(0).checkpointId();
        long watermark = committables.get(0).watermark();
        Iterator<Map.Entry<Identifier, StoreCommitter>> iterator =
                tableCommitters.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Identifier, StoreCommitter> entry = iterator.next();
            List<ManifestCommittable> committableList = committableMap.get(entry.getKey());
            StoreCommitter committer = entry.getValue();
            try {
                if (committableList != null) {
                    committer.commit(committableList);
                } else {
                    // try best to commit empty snapshot, but tableCommitters may not contain all
                    // tables
                    if (committer.forceCreatingSnapshot()) {
                        ManifestCommittable combine =
                                committer.combine(checkpointId, watermark, Collections.emptyList());
                        committer.commit(Collections.singletonList(combine));
                    }
                }
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (!skipMissingTables || !tableDropped(entry.getKey(), e)) {
                    throw e;
                }
                if (committableList == null) {
                    logSkipped(
                            entry.getKey(),
                            "forced-empty-snapshot",
                            Collections.singletonList(new ManifestCommittable(checkpointId)),
                            e);
                } else {
                    logSkipped(entry.getKey(), "commit", committableList, e);
                }
                iterator.remove();
                closeQuietly(entry.getKey(), committer);
            }
        }
    }

    @Override
    public int filterAndCommit(
            List<WrappedManifestCommittable> globalCommittables,
            boolean checkAppendFiles,
            boolean partitionMarkDoneRecoverFromState) {
        int result = 0;
        for (Map.Entry<Identifier, List<ManifestCommittable>> entry :
                groupByTable(globalCommittables).entrySet()) {
            Identifier tableId = entry.getKey();
            StoreCommitter committer = getStoreCommitter(tableId);
            if (committer == null) {
                logSkipped(tableId, "filterAndCommit-recovery", entry.getValue(), null);
                continue;
            }
            try {
                result +=
                        committer.filterAndCommit(
                                entry.getValue(),
                                checkAppendFiles,
                                partitionMarkDoneRecoverFromState);
            } catch (RuntimeException e) {
                if (!skipMissingTables || !tableDropped(tableId, e)) {
                    throw e;
                }
                logSkipped(tableId, "filterAndCommit-recovery", entry.getValue(), e);
                tableCommitters.remove(tableId);
                closeQuietly(tableId, committer);
            }
        }
        return result;
    }

    private Map<Identifier, List<ManifestCommittable>> groupByTable(
            List<WrappedManifestCommittable> committables) {
        return committables.stream()
                .flatMap(
                        wrapped -> {
                            Map<Identifier, ManifestCommittable> manifestCommittables =
                                    wrapped.manifestCommittables();
                            return manifestCommittables.entrySet().stream()
                                    .map(entry -> Tuple2.of(entry.getKey(), entry.getValue()));
                        })
                .collect(
                        Collectors.groupingBy(
                                t -> t.f0, Collectors.mapping(t -> t.f1, Collectors.toList())));
    }

    @Override
    public void snapshotState() throws Exception {
        for (StoreCommitter committer : tableCommitters.values()) {
            committer.snapshotState();
        }
    }

    @Override
    public Map<Long, List<MultiTableCommittable>> groupByCheckpoint(
            Collection<MultiTableCommittable> committables) {
        Map<Long, List<MultiTableCommittable>> grouped = new HashMap<>();
        for (MultiTableCommittable c : committables) {
            grouped.computeIfAbsent(c.checkpointId(), k -> new ArrayList<>()).add(c);
        }
        return grouped;
    }

    /** Returns null if the table does not exist and missing tables are skipped. */
    @Nullable
    private StoreCommitter getStoreCommitter(Identifier tableId) {
        StoreCommitter committer = tableCommitters.get(tableId);

        if (committer == null) {
            FileStoreTable table;
            try {
                table = (FileStoreTable) catalog.getTable(tableId).copy(getDynamicOptions(tableId));
            } catch (Catalog.TableNotExistException e) {
                if (skipMissingTables) {
                    return null;
                }
                throw new RuntimeException(
                        String.format(
                                "Failed to get committer for table %s", tableId.getFullName()),
                        e);
            }
            committer =
                    new StoreCommitter(
                            table,
                            table.newCommit(context.commitUser())
                                    .ignoreEmptyCommit(ignoreEmptyCommit),
                            context);
            tableCommitters.put(tableId, committer);
        }

        return committer;
    }

    /**
     * Whether a commit failed because the table was dropped. Looks the table up again bypassing
     * catalog caches. Failures of the lookup itself are added to {@code commitFailure} as
     * suppressed and treated as "not dropped", so the original failure is rethrown.
     */
    private boolean tableDropped(Identifier tableId, Exception commitFailure) {
        try {
            for (Catalog c = catalog; ; c = ((DelegateCatalog) c).wrapped()) {
                c.invalidateTable(tableId);
                if (!(c instanceof DelegateCatalog)) {
                    break;
                }
            }
            catalog.getTable(tableId);
            return false;
        } catch (Catalog.TableNotExistException e) {
            return true;
        } catch (Exception e) {
            if (e != commitFailure) {
                commitFailure.addSuppressed(e);
            }
            return false;
        }
    }

    /** {@code cause} is the commit failure that showed the table is gone, null if never loaded. */
    private void logSkipped(
            Identifier tableId,
            String path,
            List<ManifestCommittable> skipped,
            @Nullable Exception cause) {
        int numFiles = skipped.stream().mapToInt(m -> m.fileCommittables().size()).sum();
        List<Long> checkpointIds =
                skipped.stream()
                        .map(ManifestCommittable::identifier)
                        .distinct()
                        .collect(Collectors.toList());
        LOG.warn(
                "Skipping committables for missing table {}: path={}, checkpoints={}, "
                        + "manifestCommittables={}, fileCommittables={}, cause={}. "
                        + "Their data is dropped.",
                tableId.getFullName(),
                path,
                checkpointIds,
                skipped.size(),
                numFiles,
                cause == null
                        ? "table not found in catalog"
                        : cause.getClass().getName() + ": " + cause.getMessage());
        if (skippedTableMetrics != null) {
            skippedTableMetrics.tables.inc();
            skippedTableMetrics.committables.inc(skipped.size());
        }
    }

    private void closeQuietly(Identifier tableId, StoreCommitter committer) {
        try {
            committer.close();
        } catch (Exception e) {
            LOG.warn("Failed to close committer of dropped table {}.", tableId.getFullName(), e);
        }
    }

    private Map<String, String> getDynamicOptions(Identifier identifier) {
        if (dynamicOptionsPerTable != null) {
            Map<String, String> dynamicOptions = dynamicOptionsPerTable.get(identifier);
            if (dynamicOptions != null) {
                return dynamicOptions;
            }
        }
        return this.dynamicOptions;
    }

    @Override
    public void close() throws Exception {
        for (StoreCommitter committer : tableCommitters.values()) {
            committer.close();
        }
        if (catalog != null) {
            catalog.close();
        }
    }

    private List<Identifier> filterTables() {
        // Get all tables in the catalog
        List<String> allTables = null;
        try {
            allTables = catalog.listTables(this.tableFilter.getDbName());
        } catch (Catalog.DatabaseNotExistException e) {
            allTables = Collections.emptyList();
        }

        List<String> tblList = tableFilter.filterTables(allTables);
        return tblList.stream()
                .map(t -> Identifier.create(tableFilter.getDbName(), t))
                .collect(Collectors.toList());
    }

    /** Counters of committables skipped because their table no longer exists. */
    static class SkippedTableMetrics {

        static final String SKIPPED_TABLES = "committerSkippedMissingTables";
        static final String SKIPPED_COMMITTABLES = "committerSkippedMissingTableCommittables";

        final Counter tables;
        final Counter committables;

        private SkippedTableMetrics(MetricGroup group) {
            this.tables = group.counter(SKIPPED_TABLES);
            this.committables = group.counter(SKIPPED_COMMITTABLES);
        }

        static SkippedTableMetrics of(MetricGroup group) {
            synchronized (SKIPPED_TABLE_METRICS) {
                return SKIPPED_TABLE_METRICS.computeIfAbsent(group, SkippedTableMetrics::new);
            }
        }
    }
}
