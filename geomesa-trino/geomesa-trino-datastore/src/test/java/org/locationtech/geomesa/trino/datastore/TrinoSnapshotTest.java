/***********************************************************************
 * Copyright (c) 2013-2026 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.trino.datastore;

import org.geotools.api.data.Query;
import org.geotools.data.DataUtilities;
import org.junit.jupiter.api.Test;
import org.locationtech.geomesa.security.AuthUtils;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.sql.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.*;

class TrinoSnapshotTest {
    private static final UUID UUID_VALUE = UUID.fromString("a57f1575-486e-4dc6-8bc3-bc556608e8b4");

    private static TrinoSnapshot binding(TrinoSnapshot.Validator validator) throws Exception {
        var sft = DataUtilities.createType("events", "name:String,*geom:Point:srid=4326");
        sft.getUserData().put("trino.visibility.column", "__vis__");
        return new TrinoSnapshot("events_table", 123456789012345678L, UUID_VALUE, 2, sft, validator);
    }

    @Test void discoveryUsesPinnedSchemaAndOnlyConfiguredProducts() throws Exception {
        var store = new CapturingStore();
        store.configureSnapshots(Map.of("events", binding(() -> {})));
        assertThat(store.getTypeNames()).containsExactly("events");
        var schema = store.getSchema("events");
        assertThat(schema.getUserData()).containsEntry(TrinoSnapshot.SNAPSHOT_ID,"123456789012345678");
        assertThat(schema.getUserData()).containsEntry("trino.visibility.column", "__vis__");
        assertThat(store.sql).isEmpty();
        assertThatThrownBy(() -> store.configureSnapshots(Map.of("events",binding(() -> {}))))
            .isInstanceOf(IllegalStateException.class);
    }

    @Test void featuresCountsAndBoundsUseOneVersionAndPreserveVisibility() throws Exception {
        var store = new CapturingStore();
        store.configureSnapshots(Map.of("events",binding(() -> {})));
        var source = store.getFeatureSource("events");
        assertThat(source.getCount(new Query("events"))).isEqualTo(0);
        source.getBounds(new Query("events"));
        try (var it = source.getFeatures(new Query("events")).features()) { assertThat(it.hasNext()).isFalse(); }
        assertThat(store.sql).hasSize(3);
        for (String sql : store.sql) {
            assertThat(sql).contains("FROM \"catalog\".\"schema\".\"events_table\" FOR VERSION AS OF 123456789012345678");
            assertThat(sql).contains("__vis__");
        }
    }

    @Test void retiredBindingFailsBeforeAnySqlAndNeverRefreshesToLiveSchema() throws Exception {
        var retired = new AtomicBoolean(false);
        var store = new CapturingStore();
        store.configureSnapshots(Map.of("events",binding(() -> { if(retired.get()) throw new IOException("Snapshot retired"); })));
        var source=store.getFeatureSource("events"); source.getSchema(); retired.set(true);
        assertThatThrownBy(() -> source.getCount(new Query("events"))).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> source.getBounds(new Query("events"))).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> { try(var it=source.getFeatures().features()) { it.hasNext(); } }).hasRootCauseInstanceOf(IOException.class);
        assertThat(store.sql).isEmpty();
    }

    @Test void snapshotSchemaCopiesDoNotChangeTheStoredSchema() throws Exception {
        var pin=binding(() -> {});pin.schema().getUserData().remove("trino.visibility.column");
        assertThat(pin.schema().getUserData()).containsEntry("trino.visibility.column","__vis__");
        assertThatThrownBy(() -> new TrinoSnapshot("t",0,UUID_VALUE,1,pin.schema(),() -> {})).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void sharedMetadataClientClosesOnceWithItsStore() throws Exception {
        var store=new CapturingStore();var closed=new java.util.concurrent.atomic.AtomicInteger();
        store.configureSnapshots(Map.of("events",binding(() -> {})),() -> closed.incrementAndGet());
        assertThat(closed.get()).isZero();store.dispose();store.dispose();assertThat(closed.get()).isOne();
    }

    private static class CapturingStore extends TrinoDataStore {
        final List<String> sql = new ArrayList<>();
        CapturingStore() {
            super("unused",1,"catalog","schema",AuthUtils.getProvider(Map.of(),List.of()),"reader",null,null);
        }
        @Override Connection connect() { throw new AssertionError("Live metadata connection forbidden"); }
        @Override Connection connect(org.locationtech.geomesa.security.DelegatedIdentity user) {
            return proxy(Connection.class, (p,m,a) -> switch(m.getName()) {
                case "createStatement" -> proxy(Statement.class,(p2,m2,a2) -> {
                    if(m2.getName().equals("executeQuery")) {
                        sql.add((String)a2[0]);var once=new AtomicBoolean();
                        return proxy(ResultSet.class,(p3,m3,a3) -> switch(m3.getName()) {
                            case "next" -> ((String)a2[0]).startsWith("SELECT COUNT") && !once.getAndSet(true);
                            case "getLong" -> 0L;
                            case "getDouble" -> 0d;
                            case "wasNull" -> true;
                            default -> null;
                        });
                    }
                    return null;
                });
                default -> null;
            });
        }
    }
    private static <T> T proxy(Class<T> type,java.lang.reflect.InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(),new Class[]{type},handler));
    }
}
