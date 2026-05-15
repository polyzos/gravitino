/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.catalog.fluss;

import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.DatabaseInfo;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.catalog.fluss.tiering.FlussLakeTableRegistrar;
import org.apache.gravitino.catalog.fluss.tiering.FlussTieringLinkObserver;
import org.apache.gravitino.connector.CatalogInfo;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.SupportsSchemas;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.distributions.Strategy;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Routes Gravitino catalog operations to the Fluss Admin API via {@link FlussConnectorOps}. One
 * {@link Connection} per instance; one fresh {@link org.apache.fluss.client.admin.Admin} per
 * operation.
 */
public class FlussCatalogOperations implements CatalogOperations, SupportsSchemas, TableCatalog {

  private static final Logger LOG = LoggerFactory.getLogger(FlussCatalogOperations.class);

  /** Catalog property: how often the tiering observer polls for readable lake snapshots. */
  static final String TIERING_RECONCILE_INTERVAL_MS_KEY = "tiering.reconcile-interval-ms";

  /**
   * Catalog property: name of the Gravitino lake catalog the observer registers tier targets in.
   */
  static final String TIERING_TARGET_CATALOG_KEY = "tiering.target.catalog";

  private FlussConnectorOps ops;
  private CatalogInfo catalogInfo;
  private FlussTieringLinkObserver tieringObserver;

  /** Initializes the connection and timeout from catalog properties. */
  @Override
  public void initialize(
      Map<String, String> config, CatalogInfo info, HasPropertyMetadata propertiesMetadata)
      throws RuntimeException {
    this.catalogInfo = info;
    Configuration flussConfig = buildFlussConfig(config);
    Connection connection = ConnectionFactory.createConnection(flussConfig);
    long timeoutMs =
        parseLongOrDefault(
            config.get(FlussPropertyKeys.CLIENT_REQUEST_TIMEOUT_MS),
            FlussPropertyKeys.DEFAULT_REQUEST_TIMEOUT_MS);
    this.ops = new FlussConnectorOps(connection, timeoutMs);

    // Phase-3: start the tiering observer if the catalog opted in via a positive
    // tiering.reconcile-interval-ms. The observer scans Fluss's databases / tables directly each
    // pass: for any table with table.datalake.enabled=true whose lake counterpart in the
    // configured target catalog is not yet a Gravitino TableEntity, it probes
    // Admin.getReadableLakeSnapshot and registers the lake table (carrying
    // gravitino.tiering.source) via FlussLakeTableRegistrar. No PENDING/ACTIVE state machine —
    // Fluss owns "is tiering enabled?" and entity-store existence is the activation signal.
    long intervalMs = parseLongOrDefault(config.get(TIERING_RECONCILE_INTERVAL_MS_KEY), 0L);
    String lakeCatalogName = config.get(TIERING_TARGET_CATALOG_KEY);
    if (intervalMs > 0 && lakeCatalogName != null && !lakeCatalogName.isEmpty()) {
      try {
        GravitinoEnv env = GravitinoEnv.getInstance();
        FlussLakeTableRegistrar registrar = new FlussLakeTableRegistrar(env.tableDispatcher());
        String metalakeName = info.namespace().level(0);
        this.tieringObserver =
            new FlussTieringLinkObserver(
                this.ops,
                env.entityStore(),
                registrar,
                metalakeName,
                info.name(),
                lakeCatalogName,
                /* schema resolver: stub for the first cut — the lake table is created with no
                 * columns. A follow-up will project columns from the Fluss TableInfo so
                 * lake-side engines can resolve the table without a separate schema fetch. */
                tableInfo -> new Column[0]);
        this.tieringObserver.start(intervalMs);
        LOG.info(
            "Fluss tiering observer started for catalog {} (interval={}ms, target={})",
            info.name(),
            intervalMs,
            lakeCatalogName);
      } catch (RuntimeException bootFailure) {
        // Observer is opt-in and best-effort at bootstrap; a failure here must not prevent the
        // catalog from opening. The next server restart can retry.
        LOG.warn(
            "Failed to start Fluss tiering observer for catalog {} — tier transitions will not "
                + "happen until the observer can boot. Cause: {}",
            info.name(),
            bootFailure.getMessage());
      }
    }
  }

  // ---------- Schemas ----------

  @Override
  public NameIdentifier[] listSchemas(Namespace namespace) throws NoSuchCatalogException {
    List<String> databases = ops.withAdmin("listDatabases", Admin::listDatabases);
    // Preserve the full namespace path on each returned identifier; the server's
    // SchemaNormalizeDispatcher derives the catalog identifier from element[0] and requires
    // a non-empty namespace.
    return databases.stream()
        .map(name -> NameIdentifier.of(ArrayUtils.add(namespace.levels(), name)))
        .toArray(NameIdentifier[]::new);
  }

  @Override
  public Schema createSchema(NameIdentifier ident, String comment, Map<String, String> properties)
      throws NoSuchCatalogException, SchemaAlreadyExistsException {
    String databaseName = ident.name();
    DatabaseDescriptor descriptor =
        DatabaseDescriptor.builder()
            .comment(comment)
            .customProperties(properties == null ? Collections.emptyMap() : properties)
            .build();

    ops.withAdmin(
        "createDatabase",
        admin -> admin.createDatabase(databaseName, descriptor, false),
        "databaseName",
        databaseName);

    return FlussSchema.builder()
        .withName(databaseName)
        .withComment(comment)
        .withProperties(properties)
        .withAuditInfo(currentAudit())
        .build();
  }

  @Override
  public Schema loadSchema(NameIdentifier ident) throws NoSuchSchemaException {
    String databaseName = ident.name();

    DatabaseInfo databaseInfo =
        ops.withAdmin(
            "getDatabaseInfo",
            admin -> admin.getDatabaseInfo(databaseName),
            "databaseName",
            databaseName);
    return FlussSchema.builder()
        .withName(databaseInfo.getDatabaseName())
        .withComment(databaseInfo.getDatabaseDescriptor().getComment().orElse(null))
        .withProperties(databaseInfo.getDatabaseDescriptor().getCustomProperties())
        .withAuditInfo(currentAudit())
        .build();
  }

  @Override
  public Schema alterSchema(NameIdentifier ident, SchemaChange... changes)
      throws NoSuchSchemaException {
    // Fluss alterDatabase is limited; in Phase 1 we re-load and let unsupported changes fail.
    throw new UnsupportedOperationException(
        "Fluss does not support schema alteration through this API");
  }

  @Override
  public boolean dropSchema(NameIdentifier ident, boolean cascade) throws NonEmptySchemaException {
    String databaseName = ident.name();
    try {
      ops.withAdmin(
          "dropDatabase",
          admin -> admin.dropDatabase(databaseName, false, cascade),
          "databaseName",
          databaseName,
          "cascade",
          cascade);
      return true;
    } catch (NoSuchSchemaException e) {
      return false;
    }
  }

  // ---------- Tables ----------

  @Override
  public NameIdentifier[] listTables(Namespace namespace) throws NoSuchSchemaException {
    String databaseName = namespace.level(namespace.length() - 1);
    List<String> tables =
        ops.withAdmin(
            "listTables", admin -> admin.listTables(databaseName), "databaseName", databaseName);
    // Preserve the full namespace path on each returned identifier; the server's
    // TableNormalizeDispatcher derives the catalog identifier from element[0] and requires
    // a non-empty namespace.
    return tables.stream()
        .map(name -> NameIdentifier.of(ArrayUtils.add(namespace.levels(), name)))
        .toArray(NameIdentifier[]::new);
  }

  @Override
  public Table loadTable(NameIdentifier ident) throws NoSuchTableException {
    TablePath tablePath = pathOf(ident);
    TableInfo tableInfo =
        ops.withAdmin(
            "getTableInfo", admin -> admin.getTableInfo(tablePath), "tablePath", tablePath);
    return toGravitinoTable(tableInfo);
  }

  @Override
  public Table createTable(
      NameIdentifier ident,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes)
      throws NoSuchSchemaException, TableAlreadyExistsException {
    if (sortOrders != null && sortOrders.length > 0) {
      throw new IllegalArgumentException("Fluss tables do not support sort orders");
    }
    if (distribution != null
        && distribution.strategy() != Distributions.NONE.strategy()
        && distribution.strategy() != Strategy.HASH) {
      throw new IllegalArgumentException(
          "Fluss only supports HASH distribution, got " + distribution.strategy());
    }

    TableDescriptor descriptor =
        FlussDescriptorBuilders.buildTableDescriptor(
            columns, comment, properties, partitioning, distribution, indexes);
    TablePath tablePath = pathOf(ident);
    ops.withAdmin(
        "createTable",
        admin -> admin.createTable(tablePath, descriptor, false),
        "tablePath",
        tablePath);
    return loadTable(ident);
  }

  @Override
  public Table alterTable(NameIdentifier ident, TableChange... changes)
      throws NoSuchTableException, IllegalArgumentException {
    FlussTableChangeApplier.validate(changes);
    TablePath path = pathOf(ident);
    ops.withAdmin(
        "alterTable",
        admin -> admin.alterTable(path, FlussDescriptorBuilders.toFlussChanges(changes), false),
        "path",
        path);
    return loadTable(ident);
  }

  @Override
  public boolean dropTable(NameIdentifier ident) {
    TablePath path = pathOf(ident);
    try {
      ops.withAdmin("dropTable", admin -> admin.dropTable(path, false), "path", path);
      return true;
    } catch (NoSuchTableException e) {
      return false;
    }
  }

  @Override
  public boolean purgeTable(NameIdentifier ident) {
    return dropTable(ident);
  }

  // ---------- lifecycle ----------

  @Override
  public void close() throws IOException {
    if (tieringObserver != null) {
      try {
        tieringObserver.close();
      } catch (RuntimeException observerClose) {
        LOG.warn("Failed to close Fluss tiering observer cleanly", observerClose);
      }
    }
    if (ops != null) ops.close();
  }

  // ---------- helpers ----------
  private TablePath pathOf(NameIdentifier ident) {
    String db = ident.namespace().level(ident.namespace().length() - 1);
    return new TablePath(db, ident.name());
  }

  private FlussTable toGravitinoTable(TableInfo info) {
    List<Column> columns =
        info.getSchema().getColumns().stream()
            .map(
                c ->
                    FlussColumn.builder()
                        .withName(c.getName())
                        .withDataType(FlussDataTypeConverter.fromFluss(c.getDataType()))
                        .withComment(c.getComment().orElse(null))
                        .withNullable(c.getDataType().isNullable())
                        .build())
            .collect(Collectors.toList());

    // Indexes — Fluss only has the primary key (see FlussDescriptorBuilders).
    Index[] indexes;
    if (info.hasPrimaryKey()) {
      String[][] pkFields =
          info.getPrimaryKeys().stream().map(c -> new String[] {c}).toArray(String[][]::new);
      indexes =
          new Index[] {Indexes.primary("primary", pkFields, java.util.Collections.emptyMap())};
    } else {
      indexes = new Index[0];
    }

    // Partitioning — identity transforms only (FlussDescriptorBuilders enforces this on write).
    Transform[] partitioning;
    if (info.isPartitioned()) {
      partitioning =
          info.getPartitionKeys().stream().map(Transforms::identity).toArray(Transform[]::new);
    } else {
      partitioning = new Transform[0];
    }

    // Distribution — Fluss is HASH-only. Surface the bucket count even when the key is
    // implicit (Fluss derives a default bucket key from the PK for KV tables).
    Distribution distribution;
    if (info.hasBucketKey()) {
      NamedReference[] bucketRefs =
          info.getBucketKeys().stream().map(NamedReference::field).toArray(NamedReference[]::new);
      distribution = Distributions.hash(info.getNumBuckets(), bucketRefs);
    } else if (info.getNumBuckets() > 0) {
      distribution = Distributions.hash(info.getNumBuckets());
    } else {
      distribution = Distributions.NONE;
    }

    return FlussTable.builder()
        .withName(info.getTablePath().getTableName())
        .withColumns(columns.toArray(new Column[0]))
        .withComment(info.getComment().orElse(null))
        .withProperties(info.getProperties().toMap())
        .withPartitioning(partitioning)
        .withDistribution(distribution)
        .withIndexes(indexes)
        .withAuditInfo(currentAudit())
        .build();
  }

  private static Configuration buildFlussConfig(Map<String, String> catalogProps) {
    Configuration c = new Configuration();
    String bootstrap = catalogProps.get(FlussPropertyKeys.BOOTSTRAP_SERVERS);
    if (bootstrap == null || bootstrap.isEmpty()) {
      throw new IllegalArgumentException(
          "Missing required catalog property: " + FlussPropertyKeys.BOOTSTRAP_SERVERS);
    }
    c.setString("bootstrap.servers", bootstrap);
    // Forward gravitino.bypass.* to the Fluss client.
    catalogProps.forEach(
        (k, v) -> {
          if (k.startsWith(FlussPropertyKeys.GRAVITINO_BYPASS_PREFIX)) {
            c.setString(k.substring(FlussPropertyKeys.GRAVITINO_BYPASS_PREFIX.length()), v);
          }
        });
    return c;
  }

  private static long parseLongOrDefault(String v, long fallback) {
    try {
      return v == null ? fallback : Long.parseLong(v);
    } catch (NumberFormatException e) {
      return fallback;
    }
  }

  private AuditInfo currentAudit() {
    String creator = "unknown";
    if (catalogInfo != null && catalogInfo.auditInfo() != null) {
      creator = catalogInfo.auditInfo().creator();
    }
    return AuditInfo.builder().withCreator(creator).withCreateTime(Instant.now()).build();
  }

  @Override
  public void testConnection(
      NameIdentifier catalogIdent,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties)
      throws Exception {
    Configuration flussConfig = buildFlussConfig(properties);
    try (Connection connection = ConnectionFactory.createConnection(flussConfig);
        Admin admin = connection.getAdmin()) {
      admin.listDatabases().get();
    }
  }
}
