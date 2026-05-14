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

import org.apache.fluss.exception.DatabaseAlreadyExistException;
import org.apache.fluss.exception.DatabaseNotEmptyException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.PartitionAlreadyExistsException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TableNotPartitionedException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchPartitionException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.exceptions.UnauthorizedException;

/** Maps Fluss-side exceptions to Gravitino's exception hierarchy. */
public final class FlussExceptionMapper {
  private FlussExceptionMapper() {}

  /** Translate the given throwable; never returns null. */
  public static RuntimeException map(Throwable cause, String op, Object... ctx) {
    String message =
        (cause == null ? "null" : cause.getMessage())
            + " (op="
            + op
            + ", ctx="
            + java.util.Arrays.toString(ctx)
            + ")";

    if (cause instanceof DatabaseNotExistException) {
      return new NoSuchSchemaException("%s", message);
    }
    if (cause instanceof DatabaseAlreadyExistException) {
      return new SchemaAlreadyExistsException("%s", message);
    }
    if (cause instanceof DatabaseNotEmptyException) {
      return new NonEmptySchemaException("%s", message);
    }
    if (cause instanceof TableNotExistException) {
      return new NoSuchTableException("%s", message);
    }
    if (cause instanceof TableAlreadyExistException) {
      return new TableAlreadyExistsException("%s", message);
    }
    if (cause instanceof TableNotPartitionedException) {
      return new UnsupportedOperationException(message);
    }
    if (cause instanceof PartitionAlreadyExistsException) {
      // Map Fluss exception to its Gravitino counterpart (same simple name, different package).
      return new org.apache.gravitino.exceptions.PartitionAlreadyExistsException("%s", message);
    }
    if (cause instanceof PartitionNotExistException) {
      return new NoSuchPartitionException("%s", message);
    }
    // AuthN/AuthZ
    String simple = cause == null ? "" : cause.getClass().getSimpleName();
    if ("AuthorizationException".equals(simple)) {
      return new ForbiddenException("%s", message);
    }
    if ("AuthenticationException".equals(simple)) {
      return new UnauthorizedException("%s", (Object) message);
    }

    return new GravitinoRuntimeException(cause, "Unexpected Fluss error: %s", message);
  }
}
