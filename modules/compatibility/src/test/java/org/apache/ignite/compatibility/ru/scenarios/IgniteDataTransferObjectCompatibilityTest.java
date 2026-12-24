/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.compatibility.ru.scenarios;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteCoreFeature;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteCoreFeatureSet;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteFeatureSet;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteNodeFeatureSet;
import org.apache.ignite.internal.thread.context.OperationContext;
import org.apache.ignite.internal.thread.context.Scope;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.apache.ignite.internal.visor.VisorTaskResult;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.testframework.GridTestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.reflections.Reflections;
import org.reflections.util.ConfigurationBuilder;

import static org.apache.ignite.compatibility.ru.scenarios.DtoSamples.snapshot;
import static org.apache.ignite.internal.IgniteVersionUtils.VER;
import static org.apache.ignite.internal.processors.rollingupgrade.RollingUpgradeProcessor.OP_FEATURES_ATTR;
import static org.reflections.scanners.Scanners.SubTypes;

/**
 * Checks Java serialization of product DTOs in both directions with rolling upgrade enabled.
 * Each writer saves the expected fields as JSON before serialization and stops before the reader starts.
 */
public final class IgniteDataTransferObjectCompatibilityTest extends AbstractVersionCompatibilityTest {
    /** Checks that the newer build can read DTOs produced by the older build. */
    @Test
    public void testSourceToTarget() throws Exception {
        runIsolated(false, (node, dir) -> {
            Files.write(dir.resolve("initiator"), Marshallers.jdk().marshal(IgniteCoreFeatureSet.local()));

            exchange(node, dir, true, null);
        });

        runIsolated(true, (node, dir) -> exchange(node, dir, false, null));
    }

    /**
     * Checks that the older build can read DTOs written by the newer build, including a forwarded command.
     * The newer build may forward an older initiator's command but may not initiate one on an older receiver.
     */
    @Test
    public void testTargetToSource() throws Exception {
        runIsolated(false, (node, dir) -> {
            // Keep the expected schema independent of VisorTaskArgument.readExternal on the receiving build.
            Files.write(dir.resolve("initiator"), Marshallers.jdk().marshal(IgniteCoreFeatureSet.local()));
            Files.write(dir.resolve("original"), Marshallers.jdk().marshal(command()));
        });

        runIsolated(true, (node, dir) -> {
            exchange(node, dir, true, dir.resolve("original"));

            try (ObjectOutputStream out = new ObjectOutputStream(Files.newOutputStream(dir.resolve("target-command")))) {
                out.writeObject(IgniteCoreFeatureSet.local());
                command().writeExternal(out);
            }
        });

        runIsolated(false, (node, dir) -> {
            exchange(node, dir, false, null);

            checkTargetCommand(dir);
        });
    }

    /** Finds concrete DTO classes in the writer's product artifacts. */
    private static Set<Class<? extends IgniteDataTransferObject>> dtoTypes() throws ClassNotFoundException {
        ConfigurationBuilder cfg = new ConfigurationBuilder().setScanners(SubTypes).setUrls(
            IgniteDataTransferObject.class.getProtectionDomain().getCodeSource().getLocation(),
            IndexingQueryEngineConfiguration.class.getProtectionDomain().getCodeSource().getLocation(),
            CalciteQueryEngineConfiguration.class.getProtectionDomain().getCodeSource().getLocation());

        Set<Class<? extends IgniteDataTransferObject>> types = new LinkedHashSet<>();

        // Resolve each name explicitly: Reflections.getSubTypesOf silently omits classes it cannot load.
        for (String name : new Reflections(cfg).get(SubTypes.of(IgniteDataTransferObject.class))) {
            Class<?> cls = Class.forName(name, false, IgniteDataTransferObject.class.getClassLoader());

            if (!Modifier.isAbstract(cls.getModifiers()))
                types.add(cls.asSubclass(IgniteDataTransferObject.class));
        }

        return types;
    }

    /** Writes or checks all samples using the original initiator's features on both builds. */
    private static void exchange(IgniteEx node, Path dir, boolean write, @Nullable Path original) throws Exception {
        IgniteCoreFeatureSet features = Marshallers.jdk().unmarshal(Files.readAllBytes(dir.resolve("initiator")), null);

        // The 2.19 IDTO serializer takes no schema argument and has no operation-context attribute.
        IgniteNodeFeatureSet initiator = VER.minor() == 19 ? null : new IgniteNodeFeatureSet(features);

        // Report the first failing variant of each type, but still check the remaining variants.
        Map<String, String> errors = new TreeMap<>();
        Set<Class<? extends IgniteDataTransferObject>> types = write ? dtoTypes() : Set.of();

        if (write && !types.contains(VisorTaskArgument.class))
            errors.put(VisorTaskArgument.class.getName(), "writer: missing management envelope");

        int cnt = 0;

        try (Scope ignored = initiator == null ? null : OperationContext.set(OP_FEATURES_ATTR, initiator)) {
            for (int variant = 0; variant < DtoSamples.VARIANTS; variant++) {
                Path payload = dir.resolve("samples-" + variant);

                cnt += write ? writeSamples(payload, types, original, features, variant, errors)
                    : readSamples(payload, features, variant, errors);
            }
        }

        Path manifest = dir.resolve("manifest");

        if (write) {
            Files.write(manifest, Marshallers.jdk().marshal(new T2<>(cnt, errors)));

            X.println("[Compatibility] DTO types: " + types.size() + ", samples written: " + cnt + ", failures: " + errors.size());
        }
        else {
            T2<Integer, Map<String, String>> written = Marshallers.jdk().unmarshal(Files.readAllBytes(manifest), null);

            written.get2().forEach((name, err) -> errors.merge(name, err, (read, writeErr) -> writeErr + "; " + read));
            errors.forEach((name, err) -> node.log().error(name + ": " + err));

            assertTrue("Incompatible DTOs: " + errors.size() + ": " + errors.entrySet().stream().limit(3).toList(), errors.isEmpty());
            assertEquals("Number of samples read", written.get1().intValue(), cnt);
            assertTrue("No samples written", cnt > 0);
        }
    }

    /** Writes independently decodable samples and keeps going after a single writer failure. */
    private static int writeSamples(
        Path payload,
        Set<Class<? extends IgniteDataTransferObject>> types,
        @Nullable Path original,
        IgniteCoreFeatureSet features,
        int variant,
        Map<String, String> errors
    ) throws Exception {
        // Encode Class keys by name so one missing class cannot prevent decoding the rest of the map.
        Map<String, T2<byte[], String>> data = new LinkedHashMap<>();

        for (Class<? extends IgniteDataTransferObject> type : types) {
            if ((type == VisorTaskArgument.class && variant > 0) || (type == VisorTaskResult.class && variant > 1))
                continue;

            try {
                IgniteDataTransferObject arg;

                if (type == VisorTaskArgument.class)
                    arg = original == null ? command() : Marshallers.jdk().unmarshal(Files.readAllBytes(original), null);
                else if (type == VisorTaskResult.class) {
                    String res = variant == 0 ? "result" : null;
                    IOException err = variant == 0 ? null : new IOException("error");

                    arg = VER.minor() == 19
                        ? VisorTaskResult.class.getConstructor(Object.class, Exception.class).newInstance(res, err)
                        : new VisorTaskResult<>(res, err, OperationContext.get(OP_FEATURES_ATTR));
                }
                else
                    arg = U.newInstance(type);

                // A forwarding node must preserve the original payload, even if its own reader lost a field.
                String expected = snapshot(type == VisorTaskArgument.class ? command() : arg, true, features, variant);

                data.put(type.getName(), new T2<>(Marshallers.jdk().marshal(arg), expected));
            }
            catch (Exception | LinkageError e) {
                errors.putIfAbsent(type.getName(), "writer [variant=" + variant + "]: " + X.getThrowableList(e));
            }
        }

        Files.write(payload, Marshallers.jdk().marshal(data));

        return data.size();
    }

    /** Resolves DTO classes only inside the per-sample check. */
    private static int readSamples(Path payload, IgniteCoreFeatureSet features, int variant, Map<String, String> errors) throws Exception {
        Map<String, T2<byte[], String>> data = Marshallers.jdk().unmarshal(Files.readAllBytes(payload), null);

        for (Map.Entry<String, T2<byte[], String>> entry : data.entrySet()) {
            try {
                // Only the writer has to extend IDTO. The reader can preserve the protocol without that base class.
                Object arg = Marshallers.jdk().unmarshal(entry.getValue().get1(), null);

                String actual = snapshot(arg, false, features, variant);

                if (!entry.getKey().equals(arg.getClass().getName()) || !entry.getValue().get2().equals(actual)) {
                    errors.putIfAbsent(entry.getKey(), "reader [variant=" + variant + ", expected=" + entry.getValue().get2()
                        + ", actual=" + actual + ']');
                }

                if (arg instanceof VisorTaskArgument<?> cmd) {
                    // In 2.19 this method returned IgniteCoreFeatureSet instead of IgniteNodeFeatureSet.
                    Object initiator = VisorTaskArgument.class.getMethod("initiatorFeatures").invoke(cmd);

                    if (initiator instanceof IgniteNodeFeatureSet nodeFeatures)
                        initiator = nodeFeatures.componentFeatures(IgniteCoreFeature.COMPONENT_NAME);

                    if (!features.equals(initiator)) {
                        errors.putIfAbsent(entry.getKey(), "reader: command lost its initiator [expected=" + features
                            + ", actual=" + initiator + ']');
                    }
                }
            }
            catch (Exception | LinkageError e) {
                errors.putIfAbsent(entry.getKey(), "reader [variant=" + variant + "]: " + X.getThrowableList(e));
            }
        }

        return data.size();
    }

    /** Creates the same non-default command payload on both builds. */
    private static VisorTaskArgument<String> command() {
        return new VisorTaskArgument<>(new UUID(1, 2), "probe", true);
    }

    /** Checks that the older receiver rejects a newer initiator after the header and before the payload. */
    private static void checkTargetCommand(Path dir) throws Exception {
        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(dir.resolve("target-command")))) {
            IgniteCoreFeatureSet targetFeatures = (IgniteCoreFeatureSet)in.readObject();
            IgniteCoreFeatureSet srcFeatures = IgniteCoreFeatureSet.local();
            VisorTaskArgument<String> arg = new VisorTaskArgument<>();

            assertTrue(targetFeatures.version().compareTo(srcFeatures.version()) > 0);
            Assert.assertThrows(IOException.class, () -> arg.readExternal(in));
            assertNull(arg.getNodes());
            assertNull(arg.getArgument());
            assertFalse(arg.isDebug());

            // Compare the logical stream remainder, independent of ObjectInputStream's read-ahead.
            try (ObjectInputStream ref = new ObjectInputStream(Files.newInputStream(dir.resolve("target-command")))) {
                ref.readObject();
                assertEquals((int)GridTestUtils.getFieldValue(VisorTaskArgument.class, "MAGIC"), ref.readInt());

                IgniteCoreFeatureSet snd = new IgniteCoreFeatureSet();

                snd.readExternal(ref);
                assertEquals(targetFeatures, snd);

                byte[] body = ref.readAllBytes();

                assertTrue(body.length > 0);
                Assert.assertArrayEquals(body, in.readAllBytes());
            }
        }
    }

    /** Exercises the reference snapshot with feature sets before and after a schema change. */
    @BeforeClass
    public static void checkSchemaProjection() throws Exception {
        IgniteCoreFeatureSet loc = IgniteCoreFeatureSet.local();
        IgniteCoreFeatureSet old = new IgniteCoreFeatureSet(loc.version(), new IgniteFeatureSet());

        SchemaExample obj = new SchemaExample();
        String before = snapshot(obj, true, old, 0);

        assertEquals(0, obj.added);
        Assert.assertNotEquals(0, obj.legacy);

        String after = snapshot(obj, true, loc, 0);

        Assert.assertNotEquals(0, obj.added);
        assertEquals(before, snapshot(obj, false, old, 0));

        obj.legacy = 42;

        assertEquals(after, snapshot(obj, false, loc, 0));

        obj.required = 0;

        Assert.assertNotEquals(before, snapshot(obj, false, old, 0));
        Assert.assertNotEquals(after, snapshot(obj, false, loc, 0));
    }

    /** Example fields for the schema oracle; not registered as a product DTO. */
    private static final class SchemaExample {
        /** Always transmitted. */
        @Order(0)
        private int required;

        /** Present in the original schema. */
        @Order(value = 1, deprecatedBy = "PREV_CLUSTER_VER_DEPRECATED_FEATURE")
        private int legacy;

        /** Present in the later schema. */
        @Order(value = 2, introducedBy = "RAW_FIELDS_FEATURE")
        private int added;
    }
}
