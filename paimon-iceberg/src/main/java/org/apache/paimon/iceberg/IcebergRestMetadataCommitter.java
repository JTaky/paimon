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

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.iceberg.metadata.IcebergMetadata;
import org.apache.paimon.iceberg.metadata.IcebergSchema;
import org.apache.paimon.iceberg.metadata.IcebergSnapshot;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.Preconditions;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.iceberg.CatalogUtil.ICEBERG_CATALOG_TYPE;
import static org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED;
import static org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX;
import static org.apache.iceberg.TableProperties.RESERVED_PROPERTIES;

/**
 * commit Iceberg metadata to Iceberg's rest catalog, so the table can be visited by Iceberg's rest
 * catalog.
 */
public class IcebergRestMetadataCommitter implements IcebergMetadataCommitter {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergRestMetadataCommitter.class);

    private static final String REST_CATALOG_NAME = "rest-catalog";

    // schema the catalog creates the table with, kept so the table always has its first schema
    private static final int INITIAL_SCHEMA_ID = 0;

    private static final String REMOVE_SCHEMAS_UPDATE =
            "org.apache.iceberg.MetadataUpdate$RemoveSchemas";

    // package-private since Iceberg 1.9 and absent before, so it is looked up at runtime
    @Nullable private static final Method REMOVE_SCHEMAS = findRemoveSchemas();

    private final RESTCatalog restCatalog;
    @Nullable private final RciiRestCommitObserver observer;
    private final String icebergDatabaseName;
    private final TableIdentifier icebergTableIdentifier;
    private final IcebergOptions icebergOptions;
    private final int unknownHostMaxRetries;
    private final long unknownHostInitialRetryDelayMillis;

    // cleared for the rest of this committer's life once the catalog rejects a schema removal
    private boolean pruneUnusedSchemas;

    private Table icebergTable;

    public IcebergRestMetadataCommitter(FileStoreTable table) {
        Options options = new Options(table.options());
        icebergOptions = new IcebergOptions(options);
        unknownHostMaxRetries = options.get(IcebergOptions.UNKNOWN_HOST_RETRY_MAX_RETRIES);
        unknownHostInitialRetryDelayMillis =
                options.get(IcebergOptions.UNKNOWN_HOST_RETRY_INITIAL_DELAY_MILLIS);
        Preconditions.checkArgument(
                unknownHostMaxRetries >= 0,
                "%s must be non-negative",
                IcebergOptions.UNKNOWN_HOST_RETRY_MAX_RETRIES.key());
        Preconditions.checkArgument(
                unknownHostInitialRetryDelayMillis >= 0,
                "%s must be non-negative",
                IcebergOptions.UNKNOWN_HOST_RETRY_INITIAL_DELAY_MILLIS.key());

        pruneUnusedSchemas = icebergOptions.pruneUnusedSchemas();
        if (pruneUnusedSchemas && REMOVE_SCHEMAS == null) {
            LOG.info(
                    "Iceberg on the classpath cannot remove schemas, so unused catalog schemas "
                            + "are kept.");
        }

        Identifier identifier = Preconditions.checkNotNull(table.catalogEnvironment().identifier());
        String icebergDatabase = options.get(IcebergOptions.METASTORE_DATABASE);
        String icebergTable = options.get(IcebergOptions.METASTORE_TABLE);
        this.icebergDatabaseName =
                icebergDatabase != null && !icebergDatabase.isEmpty()
                        ? icebergDatabase
                        : identifier.getDatabaseName();
        String icebergTableName =
                icebergTable != null && !icebergTable.isEmpty()
                        ? icebergTable
                        : identifier.getTableName();
        this.icebergTableIdentifier =
                TableIdentifier.of(Namespace.of(icebergDatabaseName), icebergTableName);

        Map<String, String> restConfigs = icebergOptions.icebergRestConfig();
        this.observer = RciiRestCommitObserver.create(identifier);

        try {
            Configuration hadoopConf = new Configuration();
            hadoopConf.setClassLoader(IcebergRestMetadataCommitter.class.getClassLoader());

            this.restCatalog = initRestCatalog(restConfigs, hadoopConf);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Fail to initialize iceberg rest catalog for table: " + icebergTableIdentifier,
                    e);
        }
    }

    @Override
    public String identifier() {
        return "rest";
    }

    @Override
    public void commitMetadata(Path newMetadataPath, @Nullable Path baseMetadataPath) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void commitMetadata(
            IcebergMetadata newIcebergMetadata, @Nullable IcebergMetadata baseIcebergMetadata) {
        for (int retry = 0; ; retry++) {
            try {
                commitMetadataImpl(newIcebergMetadata, baseIcebergMetadata);
                return;
            } catch (Exception e) {
                if (!hasUnknownHostCause(e)) {
                    throw new RuntimeException(
                            "Fail to commit iceberg metadata for table: " + icebergTableIdentifier,
                            e);
                }

                if (retry == unknownHostMaxRetries) {
                    LOG.warn(
                            "Iceberg REST catalog DNS lookup failed after {} retries for table {}; "
                                    + "skipping this mirror update so the next commit can self-heal.",
                            unknownHostMaxRetries,
                            icebergTableIdentifier,
                            e);
                    return;
                }

                long delayMillis = unknownHostInitialRetryDelayMillis << retry;
                LOG.warn(
                        "Iceberg REST catalog DNS lookup failed for table {}; retrying in {} ms "
                                + "({}/{}).",
                        icebergTableIdentifier,
                        delayMillis,
                        retry + 1,
                        unknownHostMaxRetries,
                        e);
                try {
                    sleepBeforeUnknownHostRetry(delayMillis);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(
                            "Interrupted while retrying iceberg metadata commit for table: "
                                    + icebergTableIdentifier,
                            interrupted);
                }
            }
        }
    }

    void sleepBeforeUnknownHostRetry(long delayMillis) throws InterruptedException {
        Thread.sleep(delayMillis);
    }

    private static boolean hasUnknownHostCause(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof UnknownHostException) {
                return true;
            }
        }
        return false;
    }

    private void commitMetadataImpl(
            IcebergMetadata newIcebergMetadata, @Nullable IcebergMetadata baseIcebergMetadata) {

        // provisional schema ids, only used to create the table and to check the base
        TableMetadata newMetadata = toRestMetadata(newIcebergMetadata, null);

        // create database if not exist
        if (!databaseExists()) {
            createDatabase();
        }

        TableMetadata base;
        boolean isNewTable;
        try {
            if (!tableExists()) {
                LOG.info("Table {} does not exist, create it.", icebergTableIdentifier);
                icebergTable = createTable(newMetadata);
                base = ((BaseTable) icebergTable).operations().current();
                isNewTable = true;
            } else {
                icebergTable = getTable();
                base = ((BaseTable) icebergTable).operations().current();

                if (base.currentSnapshot() == null) {
                    // Table exists in the REST catalog but has no snapshots yet. This happens
                    // when a previous createTable() or recreateTable() succeeded but the
                    // subsequent commit() failed (e.g. network error, REST server timeout).
                    // Treat it as a new table — populate schemas, partition spec, and the
                    // current snapshot from scratch WITHOUT dropping and recreating the table.
                    // Routing through recreateTable() would, on a repeated commit failure,
                    // create an infinite drop+create loop.
                    LOG.info(
                            "Iceberg table {} exists but has no snapshots, treating as new table.",
                            icebergTableIdentifier);
                    isNewTable = true;
                } else if (checkBase(base, newMetadata, baseIcebergMetadata)) {
                    LOG.info("create updates with base metadata.");
                    isNewTable = false;
                } else {
                    LOG.info(
                            "create updates without base metadata. currentSnapshotId for base metadata: {}, for new metadata:{}",
                            base.currentSnapshot().snapshotId(),
                            newMetadata.currentSnapshot() != null
                                    ? newMetadata.currentSnapshot().snapshotId()
                                    : "No snapshot");
                    LOG.info("the base metadata is incorrect, we'll recreate the iceberg table.");
                    icebergTable = recreateTable(newMetadata);
                    base = ((BaseTable) icebergTable).operations().current();
                    isNewTable = true;
                }
            }
            // final schema ids: the ids the catalog assigns when these schemas are added to base
            newMetadata = toRestMetadata(newIcebergMetadata, base);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Fail to create table or get table: " + icebergTableIdentifier, e);
        }

        Set<Integer> schemaIdsToRemove =
                pruneUnusedSchemas && !isNewTable && REMOVE_SCHEMAS != null
                        ? unusedSchemaIds(base, newMetadata)
                        : Collections.emptySet();
        TableMetadata updatedForCommit =
                updatesForCorrectBase(base, newMetadata, isNewTable, schemaIdsToRemove).build();

        if (removesSchemas(updatedForCommit)) {
            try {
                commitUpdates(base, updatedForCommit, newMetadata.currentSnapshot());
                return;
            } catch (CommitFailedException e) {
                // a concurrent change, not a rejection of the schema removal
                logCommitRejected(updatedForCommit, e);
                return;
            } catch (Exception e) {
                if (hasUnknownHostCause(e)) {
                    throw new RuntimeException(
                            "Fail to commit metadata to rest catalog for table: "
                                    + icebergTableIdentifier,
                            e);
                }
                pruneUnusedSchemas = false;
                LOG.warn(
                        "Iceberg REST catalog failed a commit that removes schemas {} from table "
                                + "{}; retrying without removing schemas, and no longer removing "
                                + "schemas from this table until restart.",
                        schemaIdsToRemove,
                        icebergTableIdentifier,
                        e);
                updatedForCommit =
                        updatesForCorrectBase(base, newMetadata, isNewTable, Collections.emptySet())
                                .build();
            }
        }

        try {
            commitUpdates(base, updatedForCommit, newMetadata.currentSnapshot());
        } catch (CommitStateUnknownException e) {
            // The REST catalog returned an ambiguous response (e.g. HTTP 500/502/504) and we
            // cannot tell from the exception alone whether the commit was actually applied.
            // Whether or not it landed, the next commit attempt reloads the table fresh from the
            // REST catalog and runs checkBase() against that live state: if this commit landed,
            // the base matches and the next commit proceeds normally; if it didn't, checkBase()
            // detects the drift and recreateTable() drops and recreates the table with
            // a single snapshot that reflects the current live file set. Either way this
            // self-heals on its own, so there's nothing to gain by crashing the job over it here.
            LOG.warn(
                    "Commit to rest catalog returned an ambiguous response for snapshot {}; "
                            + "not crashing the job, the next commit attempt will self-heal via "
                            + "checkBase().",
                    updatedForCommit.currentSnapshot() == null
                            ? null
                            : updatedForCommit.currentSnapshot().snapshotId(),
                    e);
        } catch (CommitFailedException e) {
            logCommitRejected(updatedForCommit, e);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Fail to commit metadata to rest catalog for table: " + icebergTableIdentifier,
                    e);
        }
    }

    private void commitUpdates(
            TableMetadata base, TableMetadata updatedForCommit, @Nullable Snapshot candidate) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("updates:{}", updatesToString(updatedForCommit.changes()));
        }
        TableOperations operations = ((BaseTable) icebergTable).operations();
        if (observer == null) {
            operations.commit(base, updatedForCommit);
        } else {
            observer.commit(operations, base, updatedForCommit, candidate);
        }
    }

    private void logCommitRejected(TableMetadata updatedForCommit, CommitFailedException e) {
        // The REST catalog rejected our compare-and-swap because the table moved between our
        // read of the base metadata and this commit. Unlike the ambiguous case above this is
        // unambiguous -- CommitFailedException implements Iceberg's CleanableFailure, so
        // nothing landed server-side -- and it self-heals identically: the next commit reloads
        // the table and checkBase() either matches or lets recreateTable() recreate
        // it from the live file set. Paimon's own core commit already durably applied the
        // write, so only the Iceberg mirror lags, by one commit. Not worth failing a job that
        // may be mirroring thousands of tables.
        LOG.warn(
                "Commit to rest catalog was rejected for snapshot {} because the table "
                        + "changed concurrently; not crashing the job, the next commit "
                        + "attempt will self-heal via checkBase().",
                updatedForCommit.currentSnapshot() == null
                        ? null
                        : updatedForCommit.currentSnapshot().snapshotId(),
                e);
    }

    private TableMetadata.Builder updatesForCorrectBase(
            TableMetadata base,
            TableMetadata newMetadata,
            boolean isNewTable,
            Set<Integer> schemaIdsToRemove) {
        TableMetadata.Builder updateBuilder = TableMetadata.buildFrom(base);

        int schemaId = base.currentSchemaId();
        if (isNewTable) {
            Preconditions.checkArgument(
                    schemaId == INITIAL_SCHEMA_ID,
                    "the schema id for newly created iceberg table should be 0, but is %s",
                    schemaId);
            // add all schemas
            addAndSetCurrentSchema(
                    newMetadata.schemas(), newMetadata.currentSchemaId(), updateBuilder);
            updateBuilder.addPartitionSpec(newMetadata.spec());
            updateBuilder.setDefaultPartitionSpec(newMetadata.defaultSpecId());

            // add snapshot
            addNewSnapshot(newMetadata.currentSnapshot(), updateBuilder);

        } else {
            // add the schemas the catalog does not have yet, their ids were aligned with base
            List<Schema> newSchemas =
                    newMetadata.schemas().stream()
                            .filter(schema -> !base.schemasById().containsKey(schema.schemaId()))
                            .collect(Collectors.toList());
            if (!newSchemas.isEmpty() || newMetadata.currentSchemaId() != schemaId) {
                addAndSetCurrentSchema(newSchemas, newMetadata.currentSchemaId(), updateBuilder);
            }

            // add snapshot
            addNewSnapshot(newMetadata.currentSnapshot(), updateBuilder);

            // remove snapshots not in new metadata
            Set<Long> snapshotIdsToRemove = new HashSet<>();
            base.snapshots().forEach(snapshot -> snapshotIdsToRemove.add(snapshot.snapshotId()));
            Set<Long> snapshotIdsInNewMetadata =
                    newMetadata.snapshots().stream()
                            .map(Snapshot::snapshotId)
                            .collect(Collectors.toSet());
            snapshotIdsToRemove.removeAll(snapshotIdsInNewMetadata);
            removeSnapshots(snapshotIdsToRemove, updateBuilder);

            // must follow setCurrentSchema, the current schema cannot be removed
            removeSchemas(schemaIdsToRemove, updateBuilder);
        }

        updateProperties(updateBuilder);
        return updateBuilder;
    }

    private RESTCatalog initRestCatalog(Map<String, String> restConfigs, Configuration conf) {
        restConfigs.put(ICEBERG_CATALOG_TYPE, "rest");
        // Let CatalogUtil handle invalid type/catalog-impl combinations as usual.
        if (observer != null && restConfigs.get(CatalogProperties.CATALOG_IMPL) == null) {
            RESTCatalog catalog = new RESTCatalog(observer::buildClient);
            catalog.setConf(conf);
            catalog.initialize(REST_CATALOG_NAME, restConfigs);
            return catalog;
        }
        Catalog catalog = CatalogUtil.buildIcebergCatalog(REST_CATALOG_NAME, restConfigs, conf);
        return (RESTCatalog) catalog;
    }

    // -------------------------------------------------------------------------------------
    // rest catalog invoke
    // -------------------------------------------------------------------------------------

    private boolean databaseExists() {
        return restCatalog.namespaceExists(Namespace.of(icebergDatabaseName));
    }

    private boolean tableExists() {
        return restCatalog.tableExists(icebergTableIdentifier);
    }

    @VisibleForTesting
    void createDatabase() {
        try {
            restCatalog.createNamespace(Namespace.of(icebergDatabaseName));
        } catch (AlreadyExistsException e) {
            // Benign check-then-act race: another commit created the namespace concurrently.
            LOG.info(
                    "Namespace {} already exists, created concurrently by another commit.",
                    icebergDatabaseName);
        }
    }

    private Table createTable(TableMetadata newMetadata) {
        /*
        Handles fieldId incompatibility between Paimon (starts at 0) and Iceberg (starts at 1).

        Direct schema conversion shifts all fieldIds by +1, causing field disorder. While
        schemas can be updated post-creation to start at fieldId 0, creating an empty schema
        first triggers partition evolution issues that break some query engines.

        Strategy based on partition field position:
        - fieldId = 0: Creates empty schema first, partition evolution unavoidable
        - fieldId > 0: Creates dummy schema with offset fields and gap filling to preserve the partition spec
        */
        PartitionSpec spec = newMetadata.spec();
        boolean isPartitionedWithZeroFieldId =
                spec.fields().stream().anyMatch(f -> f.sourceId() == 0);
        if (spec.isUnpartitioned() || isPartitionedWithZeroFieldId) {
            if (isPartitionedWithZeroFieldId) {
                LOG.info(
                        "Partition fieldId = 0. The Iceberg REST committer will use partition evolution to support Iceberg compatibility with the Paimon schema. If you want to avoid this, use a non-zero fieldId partition field");
            }
            return createTable(new Schema(), null, newMetadata);
        } else {
            LOG.info(
                    "Partition fieldId > 0. In order to avoid partition evolution, dummy schema will be created first");

            int size =
                    spec.fields().stream().mapToInt(PartitionField::sourceId).max().orElseThrow();
            // prefill the schema with dummy fields
            NestedField[] columns = new NestedField[size];
            for (int idx = 0; idx < size; idx++) {
                int fieldId = idx + 1;
                columns[idx] =
                        NestedField.optional(fieldId, "f" + fieldId, Types.BooleanType.get());
            }
            // find and set partition fields with offset -1, so they align correctly after table
            // creation
            for (PartitionField f : spec.fields()) {
                columns[f.sourceId() - 1] = newMetadata.schema().findField(f.sourceId());
            }

            return createTable(new Schema(columns), spec, newMetadata);
        }
    }

    private Table createTable(
            Schema schema, @Nullable PartitionSpec spec, TableMetadata newMetadata) {
        try {
            // Path-based catalogs (e.g. Hadoop) derive and assign the table location themselves
            // and reject a custom one, so first try letting the catalog assign it.
            return newTableBuilder(schema, spec).create();
        } catch (RuntimeException e) {
            // Some Iceberg REST catalogs (notably AWS Glue) do not auto-assign a table location
            // and reject creation without one. Retry with the location Paimon writes its metadata
            // to, normalised to the s3:// scheme such catalogs require.
            try {
                return newTableBuilder(schema, spec)
                        .withLocation(toRestLocation(newMetadata.location()))
                        .create();
            } catch (RuntimeException retryError) {
                e.addSuppressed(retryError);
                throw e;
            }
        }
    }

    private Catalog.TableBuilder newTableBuilder(Schema schema, @Nullable PartitionSpec spec) {
        Catalog.TableBuilder builder = restCatalog.buildTable(icebergTableIdentifier, schema);
        return spec == null ? builder : builder.withPartitionSpec(spec);
    }

    /** Normalises a table location's URI scheme for the Iceberg REST catalog. */
    static String toRestLocation(String location) {
        if (location == null) {
            return null;
        }
        if (location.startsWith("s3a://")) {
            return "s3://" + location.substring("s3a://".length());
        }
        if (location.startsWith("s3n://")) {
            return "s3://" + location.substring("s3n://".length());
        }
        return location;
    }

    private Table getTable() {
        return restCatalog.loadTable(icebergTableIdentifier);
    }

    private void dropTable() {
        // set purge to false, because we don't need to delete the data files
        restCatalog.dropTable(icebergTableIdentifier, false);
    }

    private Table recreateTable(TableMetadata newMetadata) {
        try {
            dropTable();
            return createTable(newMetadata);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Fail to recreate iceberg table: " + icebergTableIdentifier, e);
        }
    }

    // -------------------------------------------------------------------------------------
    // metadata updates
    // -------------------------------------------------------------------------------------

    // add a new snapshot and point it as current snapshot
    private void addNewSnapshot(Snapshot newSnapshot, TableMetadata.Builder update) {
        update.setBranchSnapshot(newSnapshot, SnapshotRef.MAIN_BRANCH);
    }

    // remove snapshots recorded in table metadata
    private void removeSnapshots(Set<Long> snapshotIds, TableMetadata.Builder update) {
        update.removeSnapshots(snapshotIds);
    }

    // remove schemas recorded in table metadata, skipped if this Iceberg version cannot
    private void removeSchemas(Set<Integer> schemaIds, TableMetadata.Builder update) {
        if (schemaIds.isEmpty() || REMOVE_SCHEMAS == null) {
            return;
        }
        try {
            REMOVE_SCHEMAS.invoke(update, schemaIds);
        } catch (IllegalAccessException | InvocationTargetException e) {
            LOG.warn(
                    "Cannot remove schemas {} from Iceberg table {}, keeping them.",
                    schemaIds,
                    icebergTableIdentifier,
                    e instanceof InvocationTargetException ? e.getCause() : e);
        }
    }

    @Nullable
    private static Method findRemoveSchemas() {
        try {
            Method method =
                    TableMetadata.Builder.class.getDeclaredMethod("removeSchemas", Iterable.class);
            method.setAccessible(true);
            return method;
        } catch (NoSuchMethodException | RuntimeException e) {
            return null;
        }
    }

    @VisibleForTesting
    static boolean schemaRemovalSupported() {
        return REMOVE_SCHEMAS != null;
    }

    private static boolean removesSchemas(TableMetadata metadata) {
        return metadata.changes().stream()
                .anyMatch(update -> update.getClass().getName().equals(REMOVE_SCHEMAS_UPDATE));
    }

    // catalog schemas that are neither current, in the new metadata, nor used by a kept snapshot
    @VisibleForTesting
    static Set<Integer> unusedSchemaIds(TableMetadata base, TableMetadata newMetadata) {
        Set<Integer> keep = new HashSet<>();
        keep.add(INITIAL_SCHEMA_ID);
        keep.add(newMetadata.currentSchemaId());
        newMetadata.schemas().forEach(schema -> keep.add(schema.schemaId()));
        Set<Long> keptSnapshotIds = new HashSet<>();
        for (Snapshot snapshot : newMetadata.snapshots()) {
            keptSnapshotIds.add(snapshot.snapshotId());
            if (snapshot.schemaId() != null) {
                keep.add(snapshot.schemaId());
            }
        }
        for (Snapshot snapshot : base.snapshots()) {
            if (keptSnapshotIds.contains(snapshot.snapshotId()) && snapshot.schemaId() != null) {
                keep.add(snapshot.schemaId());
            }
        }

        Set<Integer> unused = new HashSet<>();
        base.schemas().forEach(schema -> unused.add(schema.schemaId()));
        unused.removeAll(keep);
        return unused;
    }

    // add schemas and set the current schema id
    private void addAndSetCurrentSchema(
            List<Schema> schemas, int currentSchemaId, TableMetadata.Builder update) {
        for (Schema schema : schemas) {
            update.addSchema(schema);
        }
        update.setCurrentSchema(currentSchemaId);
    }

    // Update Iceberg REST table properties from current IcebergOptions, but only
    // if the values differ from what the REST catalog already has. This avoids
    // emitting a redundant SetProperties update on every commit.
    //
    // This also merges in user-supplied custom properties (metadata.iceberg.table-properties.*),
    // since setProperties() merges into the existing property map rather than replacing it
    // (see TableMetadata.Builder#setProperties), so these persist across the create, recreate,
    // and steady-state update paths that all route through this method via
    // updatesForCorrectBase().
    private void updateProperties(TableMetadata.Builder update) {
        String desiredMax = String.valueOf(icebergOptions.previousVersionsMax());
        String desiredDeleteAfter = String.valueOf(icebergOptions.deleteAfterCommitEnabled());

        Map<String, String> current = icebergTable.properties();
        boolean changed =
                !desiredMax.equals(current.get(METADATA_PREVIOUS_VERSIONS_MAX))
                        || !desiredDeleteAfter.equals(
                                current.get(METADATA_DELETE_AFTER_COMMIT_ENABLED));

        Map<String, String> customProperties = customTableProperties();
        for (Map.Entry<String, String> entry : customProperties.entrySet()) {
            if (!entry.getValue().equals(current.get(entry.getKey()))) {
                changed = true;
                break;
            }
        }

        if (changed) {
            Map<String, String> properties = new HashMap<>();
            properties.put(METADATA_PREVIOUS_VERSIONS_MAX, desiredMax);
            properties.put(METADATA_DELETE_AFTER_COMMIT_ENABLED, desiredDeleteAfter);
            properties.putAll(customProperties);
            update.setProperties(properties);
        }
    }

    // Keys Paimon itself manages via dedicated options (previousVersionsMax(),
    // deleteAfterCommitEnabled()) — a custom property colliding with one of these would silently
    // override the dedicated option's value on every commit (since it's applied via putAll() after
    // the managed values), while the "changed" comparison keeps comparing against the managed
    // value, producing a redundant SetProperties update on every subsequent commit forever.
    private static final Set<String> MANAGED_PROPERTIES =
            Set.of(METADATA_PREVIOUS_VERSIONS_MAX, METADATA_DELETE_AFTER_COMMIT_ENABLED);

    // Custom table properties requested via metadata.iceberg.table-properties.<key>, with
    // Iceberg-reserved keys and Paimon-managed keys filtered out (the former because Iceberg's
    // TableMetadata rejects them outright, the latter to avoid fighting our own dedicated options).
    private Map<String, String> customTableProperties() {
        Map<String, String> customProperties = icebergOptions.icebergTableProperties();
        Map<String, String> filtered = new HashMap<>();
        customProperties.forEach(
                (key, value) -> {
                    if (RESERVED_PROPERTIES.contains(key)) {
                        LOG.warn(
                                "Ignoring custom Iceberg table property '{}' for table {}: "
                                        + "it collides with an Iceberg-reserved property.",
                                key,
                                icebergTableIdentifier);
                    } else if (MANAGED_PROPERTIES.contains(key)) {
                        LOG.warn(
                                "Ignoring custom Iceberg table property '{}' for table {}: "
                                        + "it collides with a Paimon-managed property (set "
                                        + "metadata.iceberg.previous-versions-max / "
                                        + "metadata.iceberg.delete-after-commit.enabled instead).",
                                key,
                                icebergTableIdentifier);
                    } else {
                        filtered.put(key, value);
                    }
                });
        return filtered;
    }

    // -------------------------------------------------------------------------------------
    // Utils
    // -------------------------------------------------------------------------------------

    /**
     * @param currentMetadata the current metadata used by iceberg table
     * @param newMetadata the new metadata to be committed
     * @param baseIcebergMetadata the base metadata previously written by paimon
     * @return whether the iceberg table has base metadata
     */
    private static boolean checkBase(
            TableMetadata currentMetadata,
            TableMetadata newMetadata,
            @Nullable IcebergMetadata baseIcebergMetadata) {
        // take the base metadata from IcebergCommitCallback as the first reference
        if (baseIcebergMetadata == null) {
            LOG.info(
                    "new metadata without base metadata cause base metadata from upstream is null.");
            return false;
        }

        // if the iceberg table is existed, check whether the current metadata of the table is the
        // base of the new table metadata, we use current snapshot id to check.
        // Note: callers must ensure currentMetadata.currentSnapshot() is non-null before calling
        // this method (guarded in commitMetadataImpl).
        return currentMetadata.currentSnapshot().snapshotId()
                == newMetadata.currentSnapshot().snapshotId() - 1;
    }

    private static TableMetadata toRestMetadata(
            IcebergMetadata newIcebergMetadata, @Nullable TableMetadata target) {
        return TableMetadataParser.fromJson(
                adjustMetadataForRest(newIcebergMetadata, target).toJson());
    }

    /**
     * Renumbers Paimon's schemas to the ids the catalog assigns when they are added to {@code
     * target}, or to a freshly created table when {@code target} is null.
     */
    @VisibleForTesting
    static IcebergMetadata adjustMetadataForRest(
            IcebergMetadata newIcebergMetadata, @Nullable TableMetadata target) {
        // --- Why schema IDs are renumbered ---
        // When we create an Iceberg table via the REST catalog, we register it with
        // a placeholder schema that occupies schema ID 0. TableMetadata.Builder.addSchema()
        // ignores the ID of the schema it is given: it reuses the ID of an identical schema
        // or assigns max(existing IDs) + 1. Paimon only publishes the schemas Iceberg still
        // needs, so Paimon's IDs have gaps and cannot be shifted onto the catalog's IDs.
        // Instead we replay the catalog's ID assignment against the target metadata, so
        // setCurrentSchema() and every snapshot's schema-id refer to the catalog's IDs.
        //
        // --- Why we deduplicate schemas ---
        // Option-only alterTable calls in Paimon (e.g. changing table properties
        // like metadata.iceberg.* settings) increment Paimon's internal schema
        // version without modifying the column definitions, so several Paimon schemas
        // can have identical field lists. Iceberg keeps only the first of identical
        // schemas, so we keep only unique schemas and remap currentSchemaId and snapshot
        // schemaId references to the surviving schema's ID.

        // Step 1 — Convert: produce Iceberg Schema objects so we can call sameSchema().
        TableMetadata paimonMetadata = TableMetadataParser.fromJson(newIcebergMetadata.toJson());
        Map<Integer, Schema> paimonSchemas = paimonMetadata.schemasById();

        // Step 2 — Deduplicate, keeping the first occurrence of each structure.
        List<IcebergSchema> uniqueSchemas = new ArrayList<>();
        List<Schema> uniqueIcebergSchemas = new ArrayList<>();
        Map<Integer, Integer> paimonIdToUnique = new HashMap<>();
        for (IcebergSchema icebergSchema : newIcebergMetadata.schemas()) {
            Schema schema = paimonSchemas.get(icebergSchema.schemaId());
            int index = -1;
            for (int i = 0; i < uniqueIcebergSchemas.size(); i++) {
                if (uniqueIcebergSchemas.get(i).sameSchema(schema)) {
                    index = i;
                    break;
                }
            }
            if (index < 0) {
                index = uniqueSchemas.size();
                uniqueSchemas.add(icebergSchema);
                uniqueIcebergSchemas.add(schema);
            }
            paimonIdToUnique.put(icebergSchema.schemaId(), index);
        }

        // Step 3 — Assign the IDs the catalog will give each unique schema, in order.
        List<Schema> catalogSchemas = new ArrayList<>();
        int catalogCurrentSchemaId;
        if (target == null) {
            catalogSchemas.add(new Schema(INITIAL_SCHEMA_ID, Collections.emptyList()));
            catalogCurrentSchemaId = INITIAL_SCHEMA_ID;
        } else {
            catalogSchemas.addAll(target.schemas());
            catalogCurrentSchemaId = target.currentSchemaId();
        }
        List<IcebergSchema> schemas = new ArrayList<>();
        Map<Integer, Integer> paimonIdToCatalog = new HashMap<>();
        int[] uniqueToCatalog = new int[uniqueSchemas.size()];
        for (int i = 0; i < uniqueSchemas.size(); i++) {
            Schema schema = uniqueIcebergSchemas.get(i);
            int catalogId = reuseOrCreateSchemaId(catalogSchemas, catalogCurrentSchemaId, schema);
            if (catalogSchemas.stream().noneMatch(s -> s.schemaId() == catalogId)) {
                catalogSchemas.add(
                        new Schema(catalogId, schema.columns(), schema.identifierFieldIds()));
            }
            uniqueToCatalog[i] = catalogId;
            schemas.add(new IcebergSchema(catalogId, uniqueSchemas.get(i).fields()));
        }
        paimonIdToUnique.forEach(
                (paimonId, index) -> paimonIdToCatalog.put(paimonId, uniqueToCatalog[index]));

        int currentSchemaId = paimonIdToCatalog.get(newIcebergMetadata.currentSchemaId());

        // Remap snapshot schema references so they point to the catalog's schema IDs
        List<IcebergSnapshot> snapshots =
                newIcebergMetadata.snapshots().stream()
                        .map(
                                snapshot ->
                                        new IcebergSnapshot(
                                                snapshot.sequenceNumber(),
                                                snapshot.snapshotId(),
                                                snapshot.parentSnapshotId(),
                                                snapshot.timestampMs(),
                                                snapshot.summary(),
                                                snapshot.manifestList(),
                                                paimonIdToCatalog.getOrDefault(
                                                        snapshot.schemaId(), currentSchemaId),
                                                snapshot.firstRowId(),
                                                snapshot.addedRows()))
                        .collect(Collectors.toList());

        return new IcebergMetadata(
                newIcebergMetadata.formatVersion(),
                newIcebergMetadata.tableUuid(),
                newIcebergMetadata.location(),
                newIcebergMetadata.currentSnapshotId(),
                newIcebergMetadata.lastColumnId(),
                schemas,
                currentSchemaId,
                newIcebergMetadata.partitionSpecs(),
                newIcebergMetadata.lastPartitionId(),
                snapshots,
                newIcebergMetadata.currentSnapshotId(),
                newIcebergMetadata.refs());
    }

    // mirrors TableMetadata.Builder#reuseOrCreateNewSchemaId
    private static int reuseOrCreateSchemaId(
            List<Schema> catalogSchemas, int currentSchemaId, Schema newSchema) {
        int newSchemaId = currentSchemaId;
        for (Schema schema : catalogSchemas) {
            if (schema.sameSchema(newSchema)) {
                return schema.schemaId();
            } else if (schema.schemaId() >= newSchemaId) {
                newSchemaId = schema.schemaId() + 1;
            }
        }
        return newSchemaId;
    }

    private static String updateToString(MetadataUpdate update) {
        if (update instanceof MetadataUpdate.AddSnapshot) {
            return String.format(
                    "AddSnapshot(%s)",
                    ((MetadataUpdate.AddSnapshot) update).snapshot().snapshotId());
        } else if (update instanceof MetadataUpdate.RemoveSnapshot) {
            return String.format(
                    "RemoveSnapshot(%s)", ((MetadataUpdate.RemoveSnapshot) update).snapshotId());
        } else if (update instanceof MetadataUpdate.SetSnapshotRef) {
            return String.format(
                    "SetSnapshotRef(%s, %s, %s)",
                    ((MetadataUpdate.SetSnapshotRef) update).name(),
                    ((MetadataUpdate.SetSnapshotRef) update).type(),
                    ((MetadataUpdate.SetSnapshotRef) update).snapshotId());
        } else if (update instanceof MetadataUpdate.AddSchema) {
            return String.format(
                    "AddSchema(%s)", ((MetadataUpdate.AddSchema) update).schema().schemaId());
        } else if (update instanceof MetadataUpdate.SetCurrentSchema) {
            return String.format(
                    "SetCurrentSchema(%s)", ((MetadataUpdate.SetCurrentSchema) update).schemaId());
        } else if (update.getClass().getName().equals(REMOVE_SCHEMAS_UPDATE)) {
            return "RemoveSchemas";
        } else if (update instanceof MetadataUpdate.SetProperties) {
            return String.format(
                    "SetProperties(%s)", ((MetadataUpdate.SetProperties) update).updated());
        } else {
            return update.toString();
        }
    }

    private static String updatesToString(List<MetadataUpdate> updates) {
        return updates.stream()
                .map(IcebergRestMetadataCommitter::updateToString)
                .collect(Collectors.joining(", "));
    }
}
