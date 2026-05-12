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

import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import org.apache.gravitino.connector.BaseColumn;
import org.apache.gravitino.rel.types.Type;

/** Fluss column representation. */
public class FlussColumn extends BaseColumn {

  private FlussColumn() {}

  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link FlussColumn}. */
  public static class Builder extends BaseColumnBuilder<Builder, FlussColumn> {
    @Override
    protected FlussColumn internalBuild() {
      FlussColumn c = new FlussColumn();
      c.name = Preconditions.checkNotNull(name, "name");
      c.comment = comment;
      c.dataType = Preconditions.checkNotNull(dataType, "dataType");
      c.nullable = nullable;
      c.autoIncrement = false;
      c.defaultValue = null;
      return c;
    }

    /** Optional column comment (Fluss does not enforce). */
    public Builder withComment(@Nullable String c) {
      this.comment = c;
      return this;
    }

    /** Column data type. */
    public Builder withDataType(Type t) {
      this.dataType = t;
      return this;
    }
  }
}
