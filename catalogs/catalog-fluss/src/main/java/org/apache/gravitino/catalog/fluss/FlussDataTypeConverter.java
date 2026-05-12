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

import org.apache.fluss.types.ArrayType;
import org.apache.fluss.types.BigIntType;
import org.apache.fluss.types.BinaryType;
import org.apache.fluss.types.BooleanType;
import org.apache.fluss.types.BytesType;
import org.apache.fluss.types.CharType;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DateType;
import org.apache.fluss.types.DecimalType;
import org.apache.fluss.types.DoubleType;
import org.apache.fluss.types.FloatType;
import org.apache.fluss.types.IntType;
import org.apache.fluss.types.LocalZonedTimestampType;
import org.apache.fluss.types.MapType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.SmallIntType;
import org.apache.fluss.types.StringType;
import org.apache.fluss.types.TimeType;
import org.apache.fluss.types.TimestampType;
import org.apache.fluss.types.TinyIntType;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

/** Bidirectional type converter between Gravitino types and Fluss types. */
public final class FlussDataTypeConverter {
  private FlussDataTypeConverter() {}

  /** Convert a Gravitino type to its Fluss counterpart. */
  public static DataType toFluss(Type type) {
    if (type instanceof Types.ByteType) return new TinyIntType();
    if (type instanceof Types.ShortType) return new SmallIntType();
    if (type instanceof Types.IntegerType) return new IntType();
    if (type instanceof Types.LongType) return new BigIntType();
    if (type instanceof Types.FloatType) return new FloatType();
    if (type instanceof Types.DoubleType) return new DoubleType();
    if (type instanceof Types.DecimalType) {
      Types.DecimalType d = (Types.DecimalType) type;
      return new DecimalType(d.precision(), d.scale());
    }
    if (type instanceof Types.BooleanType) return new BooleanType();
    if (type instanceof Types.StringType) return new StringType();
    if (type instanceof Types.FixedCharType) {
      return new CharType(((Types.FixedCharType) type).length());
    }
    if (type instanceof Types.VarCharType) return new StringType();
    if (type instanceof Types.BinaryType) return new BytesType();
    if (type instanceof Types.FixedType) {
      return new BinaryType(((Types.FixedType) type).length());
    }
    if (type instanceof Types.DateType) return new DateType();
    if (type instanceof Types.TimeType) return new TimeType(0);
    if (type instanceof Types.TimestampType) {
      Types.TimestampType ts = (Types.TimestampType) type;
      return ts.hasTimeZone() ? new LocalZonedTimestampType(6) : new TimestampType(6);
    }
    if (type instanceof Types.ListType) {
      Types.ListType l = (Types.ListType) type;
      return new ArrayType(l.elementNullable(), toFluss(l.elementType()));
    }
    if (type instanceof Types.MapType) {
      Types.MapType m = (Types.MapType) type;
      return new MapType(toFluss(m.keyType()), toFluss(m.valueType()));
    }
    if (type instanceof Types.StructType) {
      Types.StructType s = (Types.StructType) type;
      RowType.Builder b = RowType.builder();
      for (Types.StructType.Field f : s.fields()) {
        b.field(f.name(), toFluss(f.type()));
      }
      return b.build();
    }
    throw new IllegalArgumentException("Unsupported Gravitino type for Fluss: " + type);
  }

  /** Convert a Fluss data type back into a Gravitino type. */
  public static Type fromFluss(DataType type) {
    if (type instanceof TinyIntType) return Types.ByteType.get();
    if (type instanceof SmallIntType) return Types.ShortType.get();
    if (type instanceof IntType) return Types.IntegerType.get();
    if (type instanceof BigIntType) return Types.LongType.get();
    if (type instanceof FloatType) return Types.FloatType.get();
    if (type instanceof DoubleType) return Types.DoubleType.get();
    if (type instanceof DecimalType) {
      DecimalType d = (DecimalType) type;
      return Types.DecimalType.of(d.getPrecision(), d.getScale());
    }
    if (type instanceof BooleanType) return Types.BooleanType.get();
    if (type instanceof StringType) return Types.StringType.get();
    if (type instanceof CharType) {
      return Types.FixedCharType.of(((CharType) type).getLength());
    }
    if (type instanceof BytesType) return Types.BinaryType.get();
    if (type instanceof BinaryType) {
      return Types.FixedType.of(((BinaryType) type).getLength());
    }
    if (type instanceof DateType) return Types.DateType.get();
    if (type instanceof TimeType) return Types.TimeType.get();
    if (type instanceof TimestampType) {
      return Types.TimestampType.withoutTimeZone();
    }
    if (type instanceof LocalZonedTimestampType) {
      return Types.TimestampType.withTimeZone();
    }
    if (type instanceof ArrayType) {
      ArrayType a = (ArrayType) type;
      return Types.ListType.of(fromFluss(a.getElementType()), a.getElementType().isNullable());
    }
    if (type instanceof MapType) {
      MapType m = (MapType) type;
      return Types.MapType.of(fromFluss(m.getKeyType()), fromFluss(m.getValueType()), false);
    }
    if (type instanceof RowType) {
      RowType r = (RowType) type;
      Types.StructType.Field[] fields =
          r.getFields().stream()
              .map(
                  f ->
                      Types.StructType.Field.of(
                          f.getName(),
                          fromFluss(f.getType()),
                          f.getType().isNullable(),
                          f.getDescription().orElse(null)))
              .toArray(Types.StructType.Field[]::new);
      return Types.StructType.of(fields);
    }
    throw new IllegalArgumentException("Unsupported Fluss type for Gravitino: " + type);
  }
}
