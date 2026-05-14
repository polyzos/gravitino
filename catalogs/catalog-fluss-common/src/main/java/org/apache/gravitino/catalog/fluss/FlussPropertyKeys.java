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

/** Centralized property-name constants for the Fluss catalog. */
public final class FlussPropertyKeys {
  private FlussPropertyKeys() {}

  /** Fluss bootstrap servers list (comma-separated host:port pairs). */
  public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";

  /** Sync-call timeout for Admin futures, in milliseconds. */
  public static final String CLIENT_REQUEST_TIMEOUT_MS = "client.request-timeout-ms";

  /** Default sync timeout when not configured by the operator. */
  public static final long DEFAULT_REQUEST_TIMEOUT_MS = 60_000L;

  /**
   * Interval (ms) at which the Fluss authorization plugin runs its ACL drift reconciler. Set to
   * {@code 0} (the default) to disable reconciliation — synchronous grant/revoke pushes remain
   * active either way.
   */
  public static final String RECONCILE_INTERVAL_MS = "reconcile.interval-ms";

  /** Default value for {@link #RECONCILE_INTERVAL_MS}: reconciliation is disabled. */
  public static final long DEFAULT_RECONCILE_INTERVAL_MS = 0L;

  /** Prefix for server-side Fluss client tuning; never reaches engine runtimes. */
  public static final String GRAVITINO_BYPASS_PREFIX = "gravitino.bypass.";

  /** Table-level allow-list (Fluss `FlussConfigUtils.ALTERABLE_TABLE_OPTIONS`). */
  public static final String TABLE_DATALAKE_ENABLED = "table.datalake.enabled";

  public static final String TABLE_DATALAKE_FRESHNESS = "table.datalake.freshness";
  public static final String TABLE_DATALAKE_AUTO_COMPACTION = "table.datalake.auto-compaction";
  public static final String TABLE_LOG_TIERED_LOCAL_SEGMENTS = "table.log.tiered.local-segments";
  public static final String TABLE_AUTO_PARTITION_NUM_RETENTION =
      "table.auto-partition.num-retention";
  public static final String TABLE_STATISTICS_COLUMNS = "table.statistics.columns";
}
