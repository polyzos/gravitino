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

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.fluss.exception.DatabaseAlreadyExistException;
import org.apache.fluss.exception.DatabaseNotEmptyException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link FlussExceptionMapper}. Pure mapping — no Fluss server required. */
public class TestFlussExceptionMapper {

  @Test
  public void testMapsDatabaseNotExist() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new DatabaseNotExistException("missing"), "loadDatabase", "db1");
    assertInstanceOf(NoSuchSchemaException.class, mapped);
  }

  @Test
  public void testMapsDatabaseAlreadyExist() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new DatabaseAlreadyExistException("dup"), "createDatabase", "db1");
    assertInstanceOf(SchemaAlreadyExistsException.class, mapped);
  }

  @Test
  public void testMapsDatabaseNotEmpty() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new DatabaseNotEmptyException("not empty"), "dropDatabase", "db1");
    assertInstanceOf(NonEmptySchemaException.class, mapped);
  }

  @Test
  public void testMapsTableNotExist() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new TableNotExistException("missing"), "loadTable", "db1.t1");
    assertInstanceOf(NoSuchTableException.class, mapped);
  }

  @Test
  public void testMapsTableAlreadyExist() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new TableAlreadyExistException("dup"), "createTable", "db1.t1");
    assertInstanceOf(TableAlreadyExistsException.class, mapped);
  }

  @Test
  public void testFallsBackToGenericGravitinoRuntime() {
    RuntimeException mapped =
        FlussExceptionMapper.map(new RuntimeException("boom"), "listTables", "db1");
    assertInstanceOf(GravitinoRuntimeException.class, mapped);
  }

  @Test
  public void testMessageContainsOpAndContext() {
    RuntimeException mapped =
        FlussExceptionMapper.map(
            new TableNotExistException("missing"), "loadTable", "db1.t1", "extra");
    assertTrue(mapped.getMessage().contains("loadTable"), mapped.getMessage());
    assertTrue(mapped.getMessage().contains("db1.t1"), mapped.getMessage());
  }
}
