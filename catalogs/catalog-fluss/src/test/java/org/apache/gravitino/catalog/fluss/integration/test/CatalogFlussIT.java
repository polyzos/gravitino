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
package org.apache.gravitino.catalog.fluss.integration.test;

import static org.apache.gravitino.catalog.fluss.FlussPropertyKeys.BOOTSTRAP_SERVERS;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.DatabaseInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.fluss.FlussCatalogOperations;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.integration.test.container.FlussContainer;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.NamedReference;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Integration test for {@link FlussCatalogOperations} against a real Fluss cluster running in
 * Docker (CoordinatorServer + TabletServer + ZooKeeper via {@link ContainerSuite}).
 *
 * <p>Tests call {@link FlussCatalogOperations} directly — no Gravitino server or {@code BaseIT}
 * needed — and every assertion is cross-checked by querying the Fluss {@link Admin} API, ensuring
 * that our adapter writes the right thing to Fluss and reads it back correctly.
 *
 * <p>This mirrors {@code TestKafkaCatalogOperations} which tests {@code KafkaCatalogOperations}
 * directly against an embedded Kafka cluster.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class CatalogFlussIT {

  private static final Logger LOG = LoggerFactory.getLogger(CatalogFlussIT.class);
  private static final ContainerSuite CONTAINER_SUITE = ContainerSuite.getInstance();

  private FlussCatalogOperations ops;
  private Connection flussConnection;

  @BeforeAll
  public void setUp() throws Exception {
    Assumptions.assumeTrue(isDockerAvailable(), "Skipping: Docker daemon not reachable");
    CONTAINER_SUITE.startFlussContainer();
    FlussContainer coordinator = CONTAINER_SUITE.getFlussCoordinatorContainer();
    String bootstrapServers = coordinator.getBootstrapServers();
    LOG.info("Fluss bootstrap.servers = {}", bootstrapServers);

    Map<String, String> props = ImmutableMap.of(BOOTSTRAP_SERVERS, bootstrapServers);

    ops = new FlussCatalogOperations();
    // propertiesMetadata is not used by initialize() — null is safe
    ops.initialize(props, null, null);

    Configuration cfg = new Configuration();
    cfg.setString("bootstrap.servers", bootstrapServers);
    flussConnection = ConnectionFactory.createConnection(cfg);
  }

  @AfterAll
  public void tearDown() throws Exception {
    if (ops != null) {
      ops.close();
    }
    if (flussConnection != null) {
      flussConnection.close();
    }
  }

  // ── Schema operations ──────────────────────────────────────────────────

  @Test
  public void testCreateSchemaIsVisibleViaAdmin() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), "schema for IT", ImmutableMap.of("owner", "it"));

    try (Admin admin = flussConnection.getAdmin()) {
      List<String> dbs = admin.listDatabases().get();
      Assertions.assertTrue(dbs.contains(db), "Admin should see new database");

      DatabaseInfo info = admin.getDatabaseInfo(db).get();
      Assertions.assertEquals(
          "schema for IT", info.getDatabaseDescriptor().getComment().orElse(null));
      Assertions.assertEquals(
          "it", info.getDatabaseDescriptor().getCustomProperties().get("owner"));
    }

    ops.dropSchema(NameIdentifier.of(db), true);
  }

  @Test
  public void testLoadSchema() {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), "load me", Collections.emptyMap());

    var loaded = ops.loadSchema(NameIdentifier.of(db));
    Assertions.assertEquals(db, loaded.name());
    Assertions.assertEquals("load me", loaded.comment());

    ops.dropSchema(NameIdentifier.of(db), false);
    Assertions.assertThrows(
        NoSuchSchemaException.class, () -> ops.loadSchema(NameIdentifier.of(db)));
  }

  @Test
  public void testListSchemasIncludesAdminCreatedDatabases() throws Exception {
    String adminDb = genDb();
    try (Admin admin = flussConnection.getAdmin()) {
      admin.createDatabase(adminDb, DatabaseDescriptor.builder().build(), false).get();
    }

    NameIdentifier[] schemas = ops.listSchemas(Namespace.empty());
    Assertions.assertTrue(
        Arrays.stream(schemas).anyMatch(id -> id.name().equals(adminDb)),
        "listSchemas should include Admin-created databases");

    try (Admin admin = flussConnection.getAdmin()) {
      admin.dropDatabase(adminDb, false, false).get();
    }
  }

  @Test
  public void testCreateSchemaDuplicate() {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());
    try {
      Assertions.assertThrows(
          SchemaAlreadyExistsException.class,
          () -> ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap()));
    } finally {
      ops.dropSchema(NameIdentifier.of(db), true);
    }
  }

  @Test
  public void testDropNonEmptySchemaCascadeFalseThrows() {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());
    createPkTable(db, "child");

    Assertions.assertThrows(
        NonEmptySchemaException.class, () -> ops.dropSchema(NameIdentifier.of(db), false));

    Assertions.assertTrue(ops.dropSchema(NameIdentifier.of(db), true));
  }

  // ── Table operations ───────────────────────────────────────────────────

  @Test
  public void testCreateTableWithPrimaryKeyAndDistribution() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());

    Column[] cols = {
      Column.of("user_id", Types.LongType.get(), "uid", false, false, null),
      Column.of("event_ts", Types.TimestampType.withTimeZone(), "ts", false, false, null),
      Column.of("url", Types.StringType.get(), "page", true, false, null),
    };
    Index[] pk = {Indexes.primary("pk", new String[][] {{"user_id"}})};

    Table created =
        ops.createTable(
            NameIdentifier.of(Namespace.of(db), "page_views"),
            cols,
            "page views",
            ImmutableMap.of(),
            new Transform[0],
            Distributions.hash(8, NamedReference.field("user_id")),
            new SortOrder[0],
            pk);

    Assertions.assertEquals("page_views", created.name());
    Assertions.assertEquals(3, created.columns().length);

    try (Admin admin = flussConnection.getAdmin()) {
      TableInfo info = admin.getTableInfo(new TablePath(db, "page_views")).get();
      Assertions.assertEquals(
          ImmutableList.of("user_id", "event_ts", "url"), info.getSchema().getColumnNames());
      Assertions.assertTrue(info.getSchema().getPrimaryKey().isPresent());
      Assertions.assertEquals(
          ImmutableList.of("user_id"), info.getSchema().getPrimaryKey().get().getColumnNames());
      Assertions.assertEquals(ImmutableList.of("user_id"), info.getBucketKeys());
    }

    ops.dropTable(NameIdentifier.of(Namespace.of(db), "page_views"));
    ops.dropSchema(NameIdentifier.of(db), true);
  }

  @Test
  public void testLoadTableMatchesAdmin() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());
    createPkTable(db, "orders");

    Table loaded = ops.loadTable(NameIdentifier.of(Namespace.of(db), "orders"));
    Assertions.assertNotNull(loaded);
    Assertions.assertEquals("orders", loaded.name());

    try (Admin admin = flussConnection.getAdmin()) {
      TableInfo info = admin.getTableInfo(new TablePath(db, "orders")).get();
      Assertions.assertEquals(loaded.columns().length, info.getSchema().getColumns().size());
    }

    ops.dropTable(NameIdentifier.of(Namespace.of(db), "orders"));
    ops.dropSchema(NameIdentifier.of(db), true);
  }

  @Test
  public void testListTablesIncludesAdminCreated() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());

    try (Admin admin = flussConnection.getAdmin()) {
      Schema schema = Schema.newBuilder().column("id", DataTypes.BIGINT()).primaryKey("id").build();
      TableDescriptor desc =
          TableDescriptor.builder().schema(schema).distributedBy(2, "id").build();
      admin.createTable(new TablePath(db, "admin_table"), desc, false).get();
    }

    NameIdentifier[] tables = ops.listTables(Namespace.of(db));
    Assertions.assertTrue(
        Arrays.stream(tables).anyMatch(id -> id.name().equals("admin_table")),
        "listTables should include Admin-created table");

    ops.dropTable(NameIdentifier.of(Namespace.of(db), "admin_table"));
    ops.dropSchema(NameIdentifier.of(db), true);
  }

  @Test
  public void testCreateTableDuplicate() {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());
    NameIdentifier tbl = NameIdentifier.of(Namespace.of(db), "t");
    createPkTable(db, "t");

    Assertions.assertThrows(TableAlreadyExistsException.class, () -> createPkTable(db, "t"));

    ops.dropTable(tbl);
    ops.dropSchema(NameIdentifier.of(db), true);
  }

  @Test
  public void testDropTablePropagatesToAdmin() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());
    NameIdentifier tbl = NameIdentifier.of(Namespace.of(db), "to_drop");
    createPkTable(db, "to_drop");

    Assertions.assertTrue(ops.dropTable(tbl));
    Assertions.assertFalse(ops.dropTable(tbl), "second drop returns false");

    try (Admin admin = flussConnection.getAdmin()) {
      Assertions.assertFalse(admin.tableExists(new TablePath(db, "to_drop")).get());
    }

    Assertions.assertThrows(NoSuchTableException.class, () -> ops.loadTable(tbl));
    ops.dropSchema(NameIdentifier.of(db), true);
  }

  @Test
  public void testAlterTableSetWhitelistedProperty() throws Exception {
    String db = genDb();
    ops.createSchema(NameIdentifier.of(db), null, Collections.emptyMap());
    NameIdentifier tbl = NameIdentifier.of(Namespace.of(db), "alter_target");
    createPkTable(db, "alter_target");

    // `table.datalake.enabled` is alterable only when the cluster has datalake enabled before
    // the table was created, so use `table.log.tiered.local-segments` here — also in the Fluss
    // allow-list and free of cluster-level preconditions.
    ops.alterTable(tbl, TableChange.setProperty("table.log.tiered.local-segments", "5"));

    try (Admin admin = flussConnection.getAdmin()) {
      TableInfo info = admin.getTableInfo(new TablePath(db, "alter_target")).get();
      Assertions.assertEquals(
          "5", info.getProperties().toMap().get("table.log.tiered.local-segments"));
    }

    ops.dropTable(tbl);
    ops.dropSchema(NameIdentifier.of(db), true);
  }

  // ── Helpers ────────────────────────────────────────────────────────────

  private static String genDb() {
    return "it_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
  }

  private static boolean isDockerAvailable() {
    try {
      return org.testcontainers.DockerClientFactory.instance().isDockerAvailable();
    } catch (Exception e) {
      return false;
    }
  }

  private Table createPkTable(String db, String tableName) {
    Column[] cols = {Column.of("k", Types.LongType.get(), null, false, false, null)};
    Index[] pk = {Indexes.primary("pk", new String[][] {{"k"}})};
    return ops.createTable(
        NameIdentifier.of(Namespace.of(db), tableName),
        cols,
        null,
        ImmutableMap.of(),
        new Transform[0],
        Distributions.hash(2, NamedReference.field("k")),
        new SortOrder[0],
        pk);
  }
}
