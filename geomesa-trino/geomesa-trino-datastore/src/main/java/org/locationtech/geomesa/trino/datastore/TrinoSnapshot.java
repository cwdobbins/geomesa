/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.trino.datastore;

import org.geotools.api.feature.simple.SimpleFeatureType;
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes;

import java.io.IOException;
import java.util.Objects;
import java.util.UUID;

/**
 * Trusted, server-side binding to a retained Iceberg snapshot. The resolver must verify the
 * catalog table UUID, retained snapshot and its schema identity on every validation. A request
 * parameter or a mutable tag is not a snapshot binding. Never use live discovery as a fallback.
 */
public final class TrinoSnapshot {
    public static final String SNAPSHOT_ID = "trino.snapshot.id";
    public static final String TABLE_UUID = "trino.snapshot.table-uuid";
    public static final String SCHEMA_ID = "trino.snapshot.schema-id";

    @FunctionalInterface
    public interface Validator { void validate() throws IOException; }

    private final String table;
    private final long snapshotId;
    private final UUID tableUuid;
    private final int schemaId;
    private final SimpleFeatureType schema;
    private final Validator validator;

    public TrinoSnapshot(String table, long snapshotId, UUID tableUuid, int schemaId,
                         SimpleFeatureType schema, Validator validator) {
        if (table == null || table.isBlank() || snapshotId <= 0 || schemaId < 0) {
            throw new IllegalArgumentException("Explicit table, snapshot and schema identity required");
        }
        this.table = table;
        this.snapshotId = snapshotId;
        this.tableUuid = Objects.requireNonNull(tableUuid);
        this.schemaId = schemaId;
        this.schema = SimpleFeatureTypes.copy(Objects.requireNonNull(schema));
        this.validator = Objects.requireNonNull(validator);
        this.schema.getUserData().put(SNAPSHOT_ID, Long.toString(snapshotId));
        this.schema.getUserData().put(TABLE_UUID, tableUuid.toString());
        this.schema.getUserData().put(SCHEMA_ID, Integer.toString(schemaId));
    }

    public String table() { return table; }
    public long snapshotId() { return snapshotId; }
    public UUID tableUuid() { return tableUuid; }
    public int schemaId() { return schemaId; }
    public void validate() throws IOException { validator.validate(); }
    public SimpleFeatureType schema() throws IOException {
        validate();
        return SimpleFeatureTypes.copy(schema);
    }
}
