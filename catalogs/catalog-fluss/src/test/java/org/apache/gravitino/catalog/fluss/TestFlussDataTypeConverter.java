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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.fluss.types.DataType;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link FlussDataTypeConverter}. Pure logic — no Fluss server required. */
public class TestFlussDataTypeConverter {

  @Test
  public void testScalarRoundTrip() {
    Type[] gravitinoTypes =
        new Type[] {
          Types.ByteType.get(),
          Types.ShortType.get(),
          Types.IntegerType.get(),
          Types.LongType.get(),
          Types.FloatType.get(),
          Types.DoubleType.get(),
          Types.BooleanType.get(),
          Types.StringType.get(),
          Types.DateType.get(),
          Types.DecimalType.of(20, 4),
          Types.FixedCharType.of(8),
          Types.BinaryType.get(),
        };
    for (Type t : gravitinoTypes) {
      DataType fluss = FlussDataTypeConverter.toFluss(t);
      Type back = FlussDataTypeConverter.fromFluss(fluss);
      assertEquals(t, back, "Round-trip failed for " + t);
    }
  }

  @Test
  public void testTimestampWithAndWithoutTimeZone() {
    Type withTz = Types.TimestampType.withTimeZone();
    Type withoutTz = Types.TimestampType.withoutTimeZone();

    assertEquals(withTz, FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(withTz)));
    assertEquals(
        withoutTz, FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(withoutTz)));
  }

  @Test
  public void testDecimalPreservesPrecisionAndScale() {
    Types.DecimalType in = Types.DecimalType.of(18, 6);
    Type out = FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(in));
    Types.DecimalType d = (Types.DecimalType) out;
    assertEquals(18, d.precision());
    assertEquals(6, d.scale());
  }

  @Test
  public void testFixedCharPreservesLength() {
    Types.FixedCharType in = Types.FixedCharType.of(12);
    Type out = FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(in));
    assertInstanceOf(Types.FixedCharType.class, out);
    assertEquals(12, ((Types.FixedCharType) out).length());
  }

  @Test
  public void testListTypeRoundTrip() {
    Type list = Types.ListType.of(Types.LongType.get(), true);
    Type back = FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(list));
    assertInstanceOf(Types.ListType.class, back);
    Types.ListType lt = (Types.ListType) back;
    assertEquals(Types.LongType.get(), lt.elementType());
    assertEquals(true, lt.elementNullable());
  }

  @Test
  public void testMapTypeRoundTrip() {
    Type map = Types.MapType.of(Types.StringType.get(), Types.IntegerType.get(), false);
    Type back = FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(map));
    assertInstanceOf(Types.MapType.class, back);
    Types.MapType mt = (Types.MapType) back;
    assertEquals(Types.StringType.get(), mt.keyType());
    assertEquals(Types.IntegerType.get(), mt.valueType());
  }

  @Test
  public void testStructTypeRoundTrip() {
    Type struct =
        Types.StructType.of(
            Types.StructType.Field.of("a", Types.LongType.get(), false, "id"),
            Types.StructType.Field.of("b", Types.StringType.get(), true, "name"));
    Type back = FlussDataTypeConverter.fromFluss(FlussDataTypeConverter.toFluss(struct));
    assertInstanceOf(Types.StructType.class, back);
    Types.StructType s = (Types.StructType) back;
    assertEquals(2, s.fields().length);
    assertEquals("a", s.fields()[0].name());
    assertEquals(Types.LongType.get(), s.fields()[0].type());
    assertEquals("b", s.fields()[1].name());
    assertEquals(Types.StringType.get(), s.fields()[1].type());
  }

  @Test
  public void testUnsupportedGravitinoTypeRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () -> FlussDataTypeConverter.toFluss(Types.IntervalYearType.get()));
    assertThrows(
        IllegalArgumentException.class, () -> FlussDataTypeConverter.toFluss(Types.UUIDType.get()));
  }
}
