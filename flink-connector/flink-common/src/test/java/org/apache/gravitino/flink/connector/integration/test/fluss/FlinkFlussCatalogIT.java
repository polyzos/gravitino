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
package org.apache.gravitino.flink.connector.integration.test.fluss;

import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.flink.connector.fluss.GravitinoFlussCatalogFactoryOptions;
import org.apache.gravitino.flink.connector.integration.test.FlinkEnvIT;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.integration.test.container.FlussContainer;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Integration test for the Gravitino-Fluss Flink adapter. Brings up a Fluss cluster via {@link
 * ContainerSuite}, registers a Fluss-backed Gravitino catalog, then exercises the adapter from both
 * the Flink SQL side (which routes through the wrapped Fluss {@code FlinkCatalog}) and the
 * Gravitino client side (which routes through {@code FlussCatalogOperations} / {@code
 * FlussTableChangeApplier}). Each test triangulates with the Fluss {@code Admin} API wherever
 * possible to pin Fluss-side state independently of either adapter.
 *
 * <p>Tagged {@code gravitino-docker-test}; skipped automatically when Docker isn't reachable.
 *
 * <p><strong>How to run:</strong> this class is abstract — JUnit only discovers the concrete
 * baseline subclass {@code FlinkFlussCatalogIT118} which lives in {@code
 * :flink-connector:flink-1.18}. Invoke the test against that module, not against {@code
 * :flink-connector:flink-common} (the abstract base is not on flink-common's runnable test set):
 *
 * <pre>{@code
 * ./gradlew :flink-connector:flink-1.18:test \
 *     --tests "*FlinkFlussCatalogIT118" \
 *     -PskipDockerTests=false
 * }</pre>
 */
@Tag("gravitino-docker-test")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class FlinkFlussCatalogIT extends FlinkEnvIT {

  private static final Logger LOG = LoggerFactory.getLogger(FlinkFlussCatalogIT.class);
  private static final ContainerSuite CONTAINER_SUITE = ContainerSuite.getInstance();

  private static final String CATALOG_NAME = "gravitino_fluss_it";
  private static final String FLUSS_PROVIDER = "fluss";

  private static String flussBootstrap;
  private static Connection flussConnection;
  private static Catalog flussCatalog;

  @Override
  protected String getProvider() {
    // FlinkEnvIT branches on this only to decide whether to spin up the Iceberg REST aux service.
    // Returning the Fluss provider keeps that branch off.
    return FLUSS_PROVIDER;
  }

  @BeforeAll
  void flussSetUp() {
    Assumptions.assumeTrue(isDockerAvailable(), "Skipping: Docker daemon not reachable");
    CONTAINER_SUITE.startFlussContainer();
    FlussContainer coordinator = CONTAINER_SUITE.getFlussCoordinatorContainer();
    flussBootstrap = coordinator.getBootstrapServers();
    LOG.info("Fluss bootstrap.servers = {}", flussBootstrap);

    Configuration cfg = new Configuration();
    cfg.setString("bootstrap.servers", flussBootstrap);
    flussConnection = ConnectionFactory.createConnection(cfg);

    Preconditions.checkState(metalake != null, "metalake should not be null");
    flussCatalog =
        metalake.createCatalog(
            CATALOG_NAME,
            Catalog.Type.RELATIONAL,
            FLUSS_PROVIDER,
            "Fluss IT catalog",
            ImmutableMap.of("bootstrap.servers", flussBootstrap));
  }

  @AfterAll
  void flussTearDown() throws Exception {
    try {
      if (metalake != null && metalake.catalogExists(CATALOG_NAME)) {
        metalake.dropCatalog(CATALOG_NAME, true);
      }
    } finally {
      if (flussConnection != null) {
        flussConnection.close();
      }
    }
  }

  // ── 1. Catalog-level scenarios ────────────────────────────────────────────

  /**
   * Pins the full Flink SPI path: {@code CREATE CATALOG} resolves the Gravitino factory, persists
   * into Gravitino, surfaces through {@code tableEnv.listCatalogs()}, and a subsequent {@code DROP
   * CATALOG} removes it from both Flink and Gravitino.
   */
  @Test
  public void testCreateAndDropCatalogViaSql() {
    tableEnv.useCatalog(DEFAULT_CATALOG);
    String sqlCatalogName = "fluss_sql_only";
    sql(
        "CREATE CATALOG %s WITH (" + "  'type' = '%s'," + "  'bootstrap.servers' = '%s'" + ")",
        sqlCatalogName, GravitinoFlussCatalogFactoryOptions.IDENTIFIER, flussBootstrap);

    try {
      Assertions.assertTrue(
          Arrays.asList(tableEnv.listCatalogs()).contains(sqlCatalogName),
          "Catalog created via SQL must appear in tableEnv.listCatalogs()");
      Assertions.assertTrue(
          metalake.catalogExists(sqlCatalogName),
          "Catalog created via SQL must be persisted in Gravitino");
    } finally {
      sql("DROP CATALOG %s", sqlCatalogName);
    }
    Assertions.assertFalse(
        metalake.catalogExists(sqlCatalogName),
        "DROP CATALOG must remove the catalog from Gravitino");
    Assertions.assertFalse(
        Arrays.asList(tableEnv.listCatalogs()).contains(sqlCatalogName),
        "DROP CATALOG must remove the catalog from tableEnv");
  }

  /**
   * Fluss's FlinkCatalogFactory marks {@code bootstrap.servers} as required; the wrapper must
   * surface that validation error rather than swallow it or persist a broken catalog.
   */
  @Test
  public void testCreateCatalogMissingBootstrapRejected() {
    tableEnv.useCatalog(DEFAULT_CATALOG);
    String name = "fluss_missing_bootstrap";
    Exception ex =
        Assertions.assertThrows(
            Exception.class,
            () ->
                sql(
                    "CREATE CATALOG %s WITH ('type' = '%s')",
                    name, GravitinoFlussCatalogFactoryOptions.IDENTIFIER));
    Assertions.assertTrue(
        deepMessage(ex).toLowerCase().contains("bootstrap.servers"),
        "Failure must mention bootstrap.servers; got: " + deepMessage(ex));
    Assertions.assertFalse(metalake.catalogExists(name));
  }

  // ── 2. Database-level scenarios ───────────────────────────────────────────

  /**
   * CREATE/DROP DATABASE through Flink SQL must propagate to both Gravitino (via {@code
   * FlussCatalogOperations}) and to Fluss (verified via {@code Admin}). Three-way triangulation
   * catches regressions in either adapter half.
   */
  @Test
  public void testCreateAndDropDatabase() throws Exception {
    String db = genDb();
    tableEnv.useCatalog(CATALOG_NAME);
    sql("CREATE DATABASE %s", db);
    try {
      Assertions.assertTrue(
          flussCatalog.asSchemas().schemaExists(db),
          "CREATE DATABASE must surface as schemaExists in Gravitino");
      try (Admin admin = flussConnection.getAdmin()) {
        Assertions.assertTrue(
            admin.listDatabases().get().contains(db),
            "CREATE DATABASE must surface on the Fluss admin");
      }
    } finally {
      sql("DROP DATABASE %s", db);
    }
    Assertions.assertFalse(flussCatalog.asSchemas().schemaExists(db));
    try (Admin admin = flussConnection.getAdmin()) {
      Assertions.assertFalse(
          admin.listDatabases().get().contains(db),
          "DROP DATABASE must remove the database from Fluss");
    }
  }

  /** SHOW DATABASES must list databases created through any path. */
  @Test
  public void testListDatabases() throws Exception {
    String db1 = genDb();
    String db2 = genDb();
    tableEnv.useCatalog(CATALOG_NAME);
    sql("CREATE DATABASE %s", db1);
    sql("CREATE DATABASE %s", db2);
    try {
      List<String> shown =
          Lists.newArrayList(sql("SHOW DATABASES").collect()).stream()
              .map(r -> r.getField(0).toString())
              .collect(Collectors.toList());
      Assertions.assertTrue(shown.contains(db1), "SHOW DATABASES missing " + db1);
      Assertions.assertTrue(shown.contains(db2), "SHOW DATABASES missing " + db2);
      try (Admin admin = flussConnection.getAdmin()) {
        List<String> adminDbs = admin.listDatabases().get();
        Assertions.assertTrue(adminDbs.contains(db1));
        Assertions.assertTrue(adminDbs.contains(db2));
      }
    } finally {
      sql("DROP DATABASE %s", db1);
      sql("DROP DATABASE %s", db2);
    }
  }

  // ── 3. Table-level DDL scenarios ──────────────────────────────────────────

  /**
   * Strong DDL round-trip for a primary-key table: cross-check column count, PK presence, table
   * comment, and the {@code bucket.num} property via both {@code flussCatalog.loadTable()} and the
   * Fluss {@code Admin}.
   */
  @Test
  public void testCreatePkTableRoundTrip() throws Exception {
    String db = genDb();
    String tableName = "pk_table";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  k BIGINT NOT NULL,"
                  + "  v STRING,"
                  + "  PRIMARY KEY (k) NOT ENFORCED"
                  + ") COMMENT 'pk-table-comment' WITH ('bucket.num' = '2')",
              tableName);

          // Gravitino side.
          Table gTable = flussCatalog.asTableCatalog().loadTable(NameIdentifier.of(db, tableName));
          Assertions.assertEquals(2, gTable.columns().length);
          Assertions.assertEquals("k", gTable.columns()[0].name());
          Assertions.assertEquals("v", gTable.columns()[1].name());
          Assertions.assertEquals(1, gTable.index().length);
          Assertions.assertArrayEquals(new String[] {"k"}, gTable.index()[0].fieldNames()[0]);
          Assertions.assertEquals("2", gTable.properties().get("bucket.num"));

          // Fluss side.
          try (Admin admin = flussConnection.getAdmin()) {
            Assertions.assertTrue(admin.tableExists(new TablePath(db, tableName)).get());
            TableInfo info = admin.getTableInfo(new TablePath(db, tableName)).get();
            Assertions.assertEquals(
                "pk-table-comment",
                info.getComment().orElse(null),
                "Comment must propagate through to Fluss");
            Assertions.assertTrue(
                info.getSchema().getPrimaryKey().isPresent(), "Fluss must record the primary key");
            Assertions.assertEquals(2, info.getSchema().getColumns().size());
          } catch (Exception e) {
            fail(e);
          }

          sql("DROP TABLE %s", tableName);
          Assertions.assertFalse(
              flussCatalog.asTableCatalog().tableExists(NameIdentifier.of(db, tableName)));
          try (Admin admin = flussConnection.getAdmin()) {
            Assertions.assertFalse(admin.tableExists(new TablePath(db, tableName)).get());
          } catch (Exception e) {
            fail(e);
          }
        });
  }

  /**
   * Fluss tables without a primary key are append-only (log) tables. The current happy-path tests
   * all exercise PK tables; this guard ensures the no-PK creation path works and surfaces with no
   * PK on the Fluss side.
   */
  @Test
  public void testCreateLogTable() {
    String db = genDb();
    String tableName = "log_table";
    runInDatabase(
        db,
        () -> {
          sql("CREATE TABLE %s (k BIGINT, v STRING) WITH ('bucket.num' = '1')", tableName);

          try (Admin admin = flussConnection.getAdmin()) {
            TableInfo info = admin.getTableInfo(new TablePath(db, tableName)).get();
            Assertions.assertFalse(
                info.getSchema().getPrimaryKey().isPresent(),
                "Log table must have no primary key on the Fluss side");
            Assertions.assertEquals(2, info.getSchema().getColumns().size());
          } catch (Exception e) {
            fail(e);
          }

          Table gTable = flussCatalog.asTableCatalog().loadTable(NameIdentifier.of(db, tableName));
          Assertions.assertEquals(2, gTable.columns().length);
          Assertions.assertEquals(
              0, gTable.index().length, "Gravitino must surface zero indexes for a log table");
        });
  }

  /**
   * Wide-type DDL round-trip. Creates a table through Flink SQL covering the non-trivial slice of
   * the Fluss type matrix, then loads it through Gravitino — which exercises {@code
   * FlussDataTypeConverter.fromFluss}. This is the only test that pins more than the four primitive
   * types the simple INSERT/SELECT happy path covers.
   */
  @Test
  public void testWideTypeRoundTrip() {
    String db = genDb();
    String tableName = "wide_types";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  c_tiny TINYINT,"
                  + "  c_small SMALLINT,"
                  + "  c_int INT,"
                  + "  c_long BIGINT,"
                  + "  c_float FLOAT,"
                  + "  c_double DOUBLE,"
                  + "  c_decimal DECIMAL(10, 2),"
                  + "  c_bool BOOLEAN,"
                  + "  c_str STRING,"
                  + "  c_bytes BYTES,"
                  + "  c_date DATE,"
                  + "  c_ts TIMESTAMP(6),"
                  + "  c_ts_ltz TIMESTAMP_LTZ(6)"
                  + ") WITH ('bucket.num' = '1')",
              tableName);

          Table gTable = flussCatalog.asTableCatalog().loadTable(NameIdentifier.of(db, tableName));
          Column[] cols = gTable.columns();
          Assertions.assertEquals(13, cols.length);
          assertColumnType(cols[0], "c_tiny", Types.ByteType.get());
          assertColumnType(cols[1], "c_small", Types.ShortType.get());
          assertColumnType(cols[2], "c_int", Types.IntegerType.get());
          assertColumnType(cols[3], "c_long", Types.LongType.get());
          assertColumnType(cols[4], "c_float", Types.FloatType.get());
          assertColumnType(cols[5], "c_double", Types.DoubleType.get());
          assertColumnType(cols[6], "c_decimal", Types.DecimalType.of(10, 2));
          assertColumnType(cols[7], "c_bool", Types.BooleanType.get());
          assertColumnType(cols[8], "c_str", Types.StringType.get());
          assertColumnType(cols[9], "c_bytes", Types.BinaryType.get());
          assertColumnType(cols[10], "c_date", Types.DateType.get());
          assertColumnType(cols[11], "c_ts", Types.TimestampType.withoutTimeZone());
          assertColumnType(cols[12], "c_ts_ltz", Types.TimestampType.withTimeZone());
        });
  }

  // ── 4. DML scenarios ──────────────────────────────────────────────────────

  /** End-to-end INSERT/SELECT through the wrapped Fluss runtime factory. */
  @Test
  public void testInsertAndSelectPkTable() {
    String db = genDb();
    String tableName = "rw_table";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  k BIGINT NOT NULL,"
                  + "  v STRING,"
                  + "  PRIMARY KEY (k) NOT ENFORCED"
                  + ") WITH ('bucket.num' = '1')",
              tableName);

          awaitQuietly(sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", tableName));

          List<Row> rows =
              Lists.newArrayList(sql("SELECT k, v FROM %s ORDER BY k", tableName).collect());
          Assertions.assertEquals(3, rows.size());
          Assertions.assertEquals("+I[1, a]", rows.get(0).toString());
          Assertions.assertEquals("+I[2, b]", rows.get(1).toString());
          Assertions.assertEquals("+I[3, c]", rows.get(2).toString());
        });
  }

  // ── 5. ALTER TABLE scenarios ──────────────────────────────────────────────

  /**
   * ALTER TABLE SET of a property in {@code FlussTableChangeApplier}'s allow-list. Verified on both
   * Gravitino's {@code loadTable} and the Fluss {@code Admin}.
   */
  @Test
  public void testAlterTableSetWhitelistedProperty() {
    String db = genDb();
    String tableName = "alter_target";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  k BIGINT NOT NULL,"
                  + "  PRIMARY KEY (k) NOT ENFORCED"
                  + ") WITH ('bucket.num' = '1')",
              tableName);

          // table.log.tiered.local-segments is in the Fluss alter allow-list and has no
          // cluster-level precondition (unlike table.datalake.enabled).
          sql("ALTER TABLE %s SET ('table.log.tiered.local-segments' = '5')", tableName);

          try (Admin admin = flussConnection.getAdmin()) {
            TableInfo info = admin.getTableInfo(new TablePath(db, tableName)).get();
            Assertions.assertEquals(
                "5", info.getProperties().toMap().get("table.log.tiered.local-segments"));
          } catch (Exception e) {
            fail(e);
          }
          Table gTable = flussCatalog.asTableCatalog().loadTable(NameIdentifier.of(db, tableName));
          Assertions.assertEquals("5", gTable.properties().get("table.log.tiered.local-segments"));
        });
  }

  /**
   * The Fluss adapter must reject ALTER TABLE RENAME — Fluss has no rename API. This exercises the
   * Flink SQL → Fluss FlinkCatalog path.
   */
  @Test
  public void testAlterTableRenameRejected() {
    String db = genDb();
    String tableName = "rename_src";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  k BIGINT NOT NULL,"
                  + "  PRIMARY KEY (k) NOT ENFORCED"
                  + ") WITH ('bucket.num' = '1')",
              tableName);

          Exception ex =
              Assertions.assertThrows(
                  Exception.class, () -> sql("ALTER TABLE %s RENAME TO renamed_target", tableName));
          Assertions.assertTrue(
              deepMessage(ex).toLowerCase().contains("rename"),
              "Failure should mention rename; got: " + deepMessage(ex));
        });
  }

  /**
   * ALTER TABLE ADD COLUMN through Flink SQL must surface on both observers: Gravitino's loadTable
   * and the Fluss Admin schema.
   */
  @Test
  public void testAlterTableAddNullableColumn() {
    String db = genDb();
    String tableName = "add_col_target";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  k BIGINT NOT NULL,"
                  + "  v STRING,"
                  + "  PRIMARY KEY (k) NOT ENFORCED"
                  + ") WITH ('bucket.num' = '1')",
              tableName);

          sql("ALTER TABLE %s ADD f STRING", tableName);

          Table gTable = flussCatalog.asTableCatalog().loadTable(NameIdentifier.of(db, tableName));
          Assertions.assertEquals(3, gTable.columns().length);
          Assertions.assertEquals("f", gTable.columns()[2].name());
          Assertions.assertTrue(gTable.columns()[2].nullable());

          try (Admin admin = flussConnection.getAdmin()) {
            TableInfo info = admin.getTableInfo(new TablePath(db, tableName)).get();
            Assertions.assertEquals(3, info.getSchema().getColumns().size());
            Assertions.assertEquals("f", info.getSchema().getColumns().get(2).getName());
          } catch (Exception e) {
            fail(e);
          }
        });
  }

  // ── 6. Server-side adapter coverage (Gravitino API → FlussCatalogOperations) ──
  // The cases above all route through Flink SQL → wrapped Fluss FlinkCatalog. The tests below
  // route through the Gravitino client → FlussCatalogOperations → FlussTableChangeApplier, so
  // they pin the server-side reject rules that the SQL path can't reach.

  /**
   * {@code FlussTableChangeApplier} only permits ALTER SET on a fixed allow-list. Anything outside
   * the list must be rejected at the catalog-fluss boundary.
   */
  @Test
  public void testAlterTableSetNonWhitelistedPropertyRejectedViaGravitinoApi() {
    String db = genDb();
    String tableName = "alter_set_reject";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  k BIGINT NOT NULL,"
                  + "  PRIMARY KEY (k) NOT ENFORCED"
                  + ") WITH ('bucket.num' = '1')",
              tableName);

          NameIdentifier ident = NameIdentifier.of(db, tableName);
          Exception ex =
              Assertions.assertThrows(
                  Exception.class,
                  () ->
                      flussCatalog
                          .asTableCatalog()
                          .alterTable(ident, TableChange.setProperty("not.in.allowlist", "x")));
          Assertions.assertTrue(
              deepMessage(ex).toLowerCase().contains("allow-list")
                  || deepMessage(ex).toLowerCase().contains("not in"),
              "Failure should explain the allow-list rejection; got: " + deepMessage(ex));
        });
  }

  /**
   * {@code FlussTableChangeApplier} requires AddColumn to be nullable (Fluss 0.9 limitation).
   * Routes through the Gravitino API so the applier itself is exercised.
   */
  @Test
  public void testAlterTableAddNonNullableColumnRejectedViaGravitinoApi() {
    String db = genDb();
    String tableName = "add_not_null_reject";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  k BIGINT NOT NULL,"
                  + "  PRIMARY KEY (k) NOT ENFORCED"
                  + ") WITH ('bucket.num' = '1')",
              tableName);

          NameIdentifier ident = NameIdentifier.of(db, tableName);
          Exception ex =
              Assertions.assertThrows(
                  Exception.class,
                  () ->
                      flussCatalog
                          .asTableCatalog()
                          .alterTable(
                              ident,
                              TableChange.addColumn(
                                  new String[] {"new_col"},
                                  Types.IntegerType.get(),
                                  null,
                                  TableChange.ColumnPosition.defaultPos(),
                                  /* nullable */ false)));
          Assertions.assertTrue(
              deepMessage(ex).toLowerCase().contains("nullable"),
              "Failure should mention the nullable requirement; got: " + deepMessage(ex));
        });
  }

  /**
   * Fluss does not support DELETE COLUMN (Phase 1). Verifies the applier rejection at the
   * catalog-fluss boundary.
   */
  @Test
  public void testAlterTableDropColumnRejectedViaGravitinoApi() {
    String db = genDb();
    String tableName = "drop_col_reject";
    runInDatabase(
        db,
        () -> {
          sql(
              "CREATE TABLE %s ("
                  + "  k BIGINT NOT NULL,"
                  + "  v STRING,"
                  + "  PRIMARY KEY (k) NOT ENFORCED"
                  + ") WITH ('bucket.num' = '1')",
              tableName);

          NameIdentifier ident = NameIdentifier.of(db, tableName);
          Exception ex =
              Assertions.assertThrows(
                  Exception.class,
                  () ->
                      flussCatalog
                          .asTableCatalog()
                          .alterTable(ident, TableChange.deleteColumn(new String[] {"v"}, true)));
          Assertions.assertTrue(
              deepMessage(ex).toLowerCase().contains("modifying existing columns")
                  || deepMessage(ex).toLowerCase().contains("deletecolumn"),
              "Failure should explain the rejection; got: " + deepMessage(ex));
        });
  }

  // ── Helpers ──────────────────────────────────────────────────────────────

  private static String genDb() {
    return "fl_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
  }

  private static boolean isDockerAvailable() {
    try {
      return org.testcontainers.DockerClientFactory.instance().isDockerAvailable();
    } catch (Exception e) {
      return false;
    }
  }

  private static String deepMessage(Throwable t) {
    StringBuilder sb = new StringBuilder();
    Throwable cur = t;
    while (cur != null) {
      if (cur.getMessage() != null) {
        if (sb.length() > 0) {
          sb.append(" | ");
        }
        sb.append(cur.getMessage());
      }
      cur = cur.getCause();
    }
    return sb.toString();
  }

  private void runInDatabase(String db, Runnable body) {
    tableEnv.useCatalog(CATALOG_NAME);
    flussCatalog.asSchemas().createSchema(db, null, Collections.emptyMap());
    try {
      tableEnv.useDatabase(db);
      body.run();
    } finally {
      try {
        clearTableInSchema();
      } finally {
        flussCatalog.asSchemas().dropSchema(db, true);
      }
    }
  }

  private static void awaitQuietly(TableResult tr) {
    try {
      tr.await();
    } catch (Exception e) {
      fail(e);
    }
  }

  private static void assertColumnType(Column actual, String expectedName, Type expectedType) {
    Assertions.assertEquals(expectedName, actual.name());
    Assertions.assertEquals(
        expectedType,
        actual.dataType(),
        "Column " + expectedName + " has unexpected Gravitino type");
  }
}
