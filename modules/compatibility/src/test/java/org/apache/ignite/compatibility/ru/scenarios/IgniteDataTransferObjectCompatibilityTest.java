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
import org.apache.ignite.internal.management.property.PropertyOperationResult;
import org.apache.ignite.internal.management.property.PropertySetCommandArg;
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
        runIsolated(false, (node, dir) -> writeSamples(dir, IgniteCoreFeatureSet.local(), null));
        runIsolated(true, IgniteDataTransferObjectCompatibilityTest::readSamples);
    }

    /**
     * Checks that the older build can read DTOs written by the newer build, including a forwarded command.
     * The older build starts twice: first to issue the command, then to read the newer build's output.
     * {@link VisorTaskArgument#readExternal} checks the original initiator, so the older receiver must accept
     * the forwarded command but reject the same command issued directly by the newer build.
     */
    @Test
    public void testTargetToSource() throws Exception {
        runIsolated(false, (node, dir) -> {
            IgniteCoreFeatureSet features = IgniteCoreFeatureSet.local();

            // Deriving the expected schema from the decoded command would hide a corrupted initiator header.
            Files.write(dir.resolve("initiator"), Marshallers.jdk().marshal(features));
            Files.write(dir.resolve("original"), Marshallers.jdk().marshal(writeSample(VisorTaskArgument.class, features, 0, null)));
        });

        runIsolated(true, (node, dir) -> {
            IgniteCoreFeatureSet features = Marshallers.jdk().unmarshal(Files.readAllBytes(dir.resolve("initiator")), null);
            T2<byte[], String> original = Marshallers.jdk().unmarshal(Files.readAllBytes(dir.resolve("original")), null);

            writeSamples(dir, features, original);

            // Call writeExternal directly so the rejection check can inspect the unread payload.
            try (ObjectOutputStream out = new ObjectOutputStream(Files.newOutputStream(dir.resolve("target-command")))) {
                out.writeObject(IgniteCoreFeatureSet.local());
                command().writeExternal(out);
            }
        });

        runIsolated(false, (node, dir) -> {
            readSamples(node, dir);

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

    /**
     * Supplies the features that the management envelope normally sets for nested DTOs. Enabling RU alone
     * does not select a schema for a DTO serialized on its own. Ignite 2.19 has no such context attribute.
     */
    private static @Nullable Scope initiatorScope(IgniteCoreFeatureSet features) {
        return VER.minor() == 19 ? null : OperationContext.set(OP_FEATURES_ATTR, new IgniteNodeFeatureSet(features));
    }

    /**
     * Writes a map per variant and records the first writer failure for each DTO.
     * Each key is the DTO's binary name from {@link Class#getName()}. Using {@code Class} keys would require
     * the reader to resolve every DTO class when deserializing the map. With names, the reader can report
     * a missing class when it reads that DTO and continue checking the remaining entries.
     */
    private static void writeSamples(Path dir, IgniteCoreFeatureSet features, @Nullable T2<byte[], String> original) throws Exception {
        if (original == null)
            Files.write(dir.resolve("initiator"), Marshallers.jdk().marshal(features));

        Set<Class<? extends IgniteDataTransferObject>> types = dtoTypes();
        Map<String, String> errors = new TreeMap<>();

        assertTrue("Missing management envelope", types.contains(VisorTaskArgument.class));

        int cnt = 0;

        try (Scope ignored = initiatorScope(features)) {
            for (int variant = 0; variant < DtoSamples.VARIANTS; variant++) {
                Map<String, T2<byte[], String>> data = new LinkedHashMap<>();

                for (Class<? extends IgniteDataTransferObject> type : types) {
                    // The envelopes have fixed samples: one command and two mutually exclusive outcomes (result or error).
                    if ((type == VisorTaskArgument.class && variant > 0) || (type == VisorTaskResult.class && variant > 1))
                        continue;

                    try {
                        data.put(type.getName(), writeSample(type, features, variant, original));
                    }
                    catch (Exception | LinkageError e) {
                        errors.putIfAbsent(type.getName(), "writer [variant=" + variant + "]: " + X.getThrowableList(e));
                    }
                }

                Files.write(dir.resolve("samples-" + variant), Marshallers.jdk().marshal(data));

                cnt += data.size();
            }
        }

        Files.write(dir.resolve("manifest"), Marshallers.jdk().marshal(new T2<>(cnt, errors)));

        X.println("[Compatibility] DTO types: " + types.size() + ", samples written: " + cnt + ", failures: " + errors.size());
    }

    /** Captures fields before serialization and preserves the original JSON when forwarding a command. */
    private static T2<byte[], String> writeSample(
        Class<? extends IgniteDataTransferObject> type,
        IgniteCoreFeatureSet features,
        int variant,
        @Nullable T2<byte[], String> original
    ) throws Exception {
        Object arg;
        String expected;

        if (type == VisorTaskArgument.class) {
            arg = original == null ? command() : readSample(type.getName(), original, features);
            expected = original == null ? snapshot(arg, features, null) : original.get2();
        }
        else if (type == VisorTaskResult.class) {
            PropertyOperationResult res = variant == 0 ? new PropertyOperationResult("result") : null;
            IOException err = variant == 0 ? null : new IOException("error");

            // Use reflection for the 2.19 constructor because later builds require a third argument: the initiator's features.
            arg = VER.minor() == 19
                ? VisorTaskResult.class.getConstructor(Object.class, Exception.class).newInstance(res, err)
                : new VisorTaskResult<>(res, err, OperationContext.get(OP_FEATURES_ATTR));

            expected = snapshot(arg, features, null);
        }
        else {
            arg = U.newInstance(type);
            expected = snapshot(arg, features, variant);
        }

        return new T2<>(Marshallers.jdk().marshal(arg), expected);
    }

    /** Checks each class and its fields before reporting failures from either JVM. */
    private static void readSamples(IgniteEx node, Path dir) throws Exception {
        IgniteCoreFeatureSet features = Marshallers.jdk().unmarshal(Files.readAllBytes(dir.resolve("initiator")), null);
        T2<Integer, Map<String, String>> manifest = Marshallers.jdk().unmarshal(Files.readAllBytes(dir.resolve("manifest")), null);
        Map<String, String> errors = manifest.get2();

        int cnt = 0;

        try (Scope ignored = initiatorScope(features)) {
            for (int variant = 0; variant < DtoSamples.VARIANTS; variant++) {
                byte[] bytes = Files.readAllBytes(dir.resolve("samples-" + variant));
                Map<String, T2<byte[], String>> data = Marshallers.jdk().unmarshal(bytes, null);

                for (Map.Entry<String, T2<byte[], String>> entry : data.entrySet()) {
                    try {
                        readSample(entry.getKey(), entry.getValue(), features);

                        cnt++;
                    }
                    catch (Exception | LinkageError e) {
                        errors.putIfAbsent(entry.getKey(), "reader [variant=" + variant + "]: " + X.getThrowableList(e));
                    }
                }
            }
        }

        errors.forEach((name, err) -> node.log().error(name + ": " + err));

        assertTrue("Incompatible DTOs: " + errors.size() + ": " + errors.entrySet().stream().limit(3).toList(), errors.isEmpty());
        assertEquals("Number of samples read", manifest.get1().intValue(), cnt);
        assertTrue("No samples written", cnt > 0);
    }

    /** Checks the class, payload and command initiator before returning the decoded object for forwarding. */
    private static Object readSample(String name, T2<byte[], String> data, IgniteCoreFeatureSet features) throws Exception {
        Object obj = Marshallers.jdk().unmarshal(data.get1(), null);

        if (!name.equals(obj.getClass().getName()))
            throw new IllegalStateException("Unexpected DTO class: " + obj.getClass().getName());

        String actual = snapshot(obj, features, null);

        if (!data.get2().equals(actual))
            throw new IllegalStateException("DTO fields differ [expected=" + data.get2() + ", actual=" + actual + ']');

        if (obj instanceof VisorTaskArgument<?> cmd) {
            // The return type changed from IgniteCoreFeatureSet to IgniteNodeFeatureSet after 2.19.
            Object initiator = VisorTaskArgument.class.getMethod("initiatorFeatures").invoke(cmd);

            if (initiator instanceof IgniteNodeFeatureSet nodeFeatures)
                initiator = nodeFeatures.componentFeatures(IgniteCoreFeature.COMPONENT_NAME);

            if (!features.equals(initiator))
                throw new IllegalStateException("Command lost its initiator [expected=" + features + ", actual=" + initiator + ']');
        }

        return obj;
    }

    /** Creates a command with both inherited and declared fields in its nested DTO. */
    private static VisorTaskArgument<PropertySetCommandArg> command() {
        PropertySetCommandArg arg = new PropertySetCommandArg();

        arg.name("property");
        arg.val("value");

        return new VisorTaskArgument<>(new UUID(1, 2), arg, true);
    }

    /** Checks that the older receiver rejects a newer initiator after the header and before the payload. */
    private static void checkTargetCommand(Path dir) throws Exception {
        Path file = dir.resolve("target-command");

        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(file));
             ObjectInputStream ref = new ObjectInputStream(Files.newInputStream(file))) {
            IgniteCoreFeatureSet targetFeatures = (IgniteCoreFeatureSet)in.readObject();

            assertTrue(targetFeatures.version().compareTo(IgniteCoreFeatureSet.local().version()) > 0);

            VisorTaskArgument<?> arg = new VisorTaskArgument<>();

            Assert.assertThrows(IOException.class, () -> arg.readExternal(in));
            assertNull(arg.getNodes());
            assertNull(arg.getArgument());
            assertFalse(arg.isDebug());

            // A bad magic number also causes IOException. Parse the header independently and verify that
            // readExternal stopped exactly before the body, accounting for ObjectInputStream's read-ahead.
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

    /** Checks the JSON field selection even when none of the product DTOs in the selected builds has a feature gate. */
    @BeforeClass
    public static void checkSchemaProjection() throws Exception {
        IgniteCoreFeatureSet loc = IgniteCoreFeatureSet.local();
        IgniteCoreFeatureSet old = new IgniteCoreFeatureSet(loc.version(), new IgniteFeatureSet());

        SchemaExample obj = new SchemaExample();
        String before = snapshot(obj, old, 0);

        assertEquals(0, obj.added);
        Assert.assertNotEquals(0, obj.legacy);

        String after = snapshot(obj, loc, 0);

        Assert.assertNotEquals(0, obj.added);
        assertEquals(before, snapshot(obj, old, null));

        obj.legacy = 42;

        assertEquals(after, snapshot(obj, loc, null));

        obj.required = 0;

        Assert.assertNotEquals(before, snapshot(obj, old, null));
        Assert.assertNotEquals(after, snapshot(obj, loc, null));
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
