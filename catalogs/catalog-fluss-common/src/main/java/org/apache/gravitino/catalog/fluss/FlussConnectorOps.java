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

import java.io.Closeable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.admin.Admin;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lifecycle + async-to-sync helper. Holds exactly one {@link Connection} per catalog instance
 * (thread-safe in Fluss) and mints a fresh {@link Admin} per operation (not thread-safe). Every
 * future is bounded by a configurable timeout and routed through {@link FlussExceptionMapper}.
 */
public final class FlussConnectorOps implements Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(FlussConnectorOps.class);

  private final Connection connection;
  private final long requestTimeoutMs;

  @FunctionalInterface
  public interface AdminFn<T> {
    CompletableFuture<T> apply(Admin admin);
  }

  public FlussConnectorOps(Connection connection, long requestTimeoutMs) {
    this.connection = connection;
    this.requestTimeoutMs = requestTimeoutMs;
  }

  /** Runs an Admin-bound future with a fresh Admin, timeout, and exception translation. */
  public <T> T withAdmin(String op, AdminFn<T> fn, Object... ctx) {
    Admin admin = connection.getAdmin();
    try {
      return sync(fn.apply(admin), op, ctx);
    } finally {
      try {
        admin.close();
      } catch (Exception e) {
        LOG.warn("Failed to close Fluss admin cleanly", e);
      }
    }
  }

  /** Blocks on a future with the catalog's configured timeout. Never call from a callback. */
  public <T> T sync(CompletableFuture<T> future, String op, Object... ctx) {
    try {
      return future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
    } catch (ExecutionException e) {
      throw FlussExceptionMapper.map(e.getCause(), op, ctx);
    } catch (TimeoutException e) {
      throw new GravitinoRuntimeException(e, "Fluss %s timed out after %dms", op, requestTimeoutMs);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new GravitinoRuntimeException(e, "Interrupted during Fluss %s", op);
    }
  }

  @Override
  public void close() {
    try {
      connection.close();
    } catch (Exception e) {
      LOG.warn("Failed to close Fluss connection cleanly", e);
    }
  }
}
