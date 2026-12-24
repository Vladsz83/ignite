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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteBinary;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.NodeConfiguration;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.binary.BinaryMetadata;
import org.apache.ignite.internal.binary.BinaryTypeImpl;
import org.apache.ignite.internal.binary.BinaryUtils;
import org.apache.ignite.internal.binary.builder.BinaryObjectBuilderEx;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteCallable;
import org.junit.Test;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PORT_OFFSET;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.serverAddresses;
import static org.junit.Assume.assumeTrue;

/** Checks binary metadata exchange between servers, thin clients and successive owners of a persistent store. */
public class BinaryMetadataCompatibilityTest extends AbstractVersionCompatibilityTest {
    /** Work directories shared only by nodes of the current test. */
    private Path dir;

    /** Checks metadata published by the older server after the newer server joins. */
    @Test
    public void testSourceToTarget() throws Exception {
        checkMixedCluster(true);
    }

    /** Checks metadata published by the newer server while the older server is still running. */
    @Test
    public void testTargetToSource() throws Exception {
        checkMixedCluster(false);
    }

    /** Reads persisted metadata before the newer server registers any of the test types. */
    @Test
    public void testPersistedTypes() throws Exception {
        cfg = new RollingUpgradeConfig(Storage.PDS);

        startGrid(1, cfg.source(), new NodeConfiguration(cfg, 1, false, dir.toString(), true), node -> {
            // Close the writer before the runner signals completion so all metadata reaches the store.
            try (node) {
                node.cluster().state(ClusterState.ACTIVE);

                publish(node.binary());
            }
        });

        stopAllGrids();

        startGrid(1, cfg.target(), new NodeConfiguration(cfg, 1, true, dir.toString(), true), node -> {
            try (node) {
                node.cluster().state(ClusterState.ACTIVE);

                checkTypes(node.binary());
            }
        });
    }

    /** Starts the older server first so the newer one can join in upgrade mode. */
    private void checkMixedCluster(boolean publishOnSource) throws Exception {
        cfg = new RollingUpgradeConfig(Storage.IN_MEMORY);

        assumeTrue("Ignite 2.18 uses a different RU API and TCP discovery header", cfg.supportsRollingUpgrade());

        NodeConfiguration src = new NodeConfiguration(cfg, 1, false, dir.resolve("source").toString(), true);
        NodeConfiguration target = new NodeConfiguration(cfg, 2, true, dir.resolve("target").toString(), false);

        startGrid(1, cfg.source(), src, node -> {
            try {
                ((IgniteEx)node).context().rollingUpgrade().enableVersionUpgrade();
            }
            catch (IgniteCheckedException e) {
                throw U.convertException(e);
            }
        });

        startGrid(2, cfg.target(), target, node -> {
            try (node) {
                assertTrue(((IgniteEx)node).context().rollingUpgrade().isVersionUpgradeEnabled());

                if (publishOnSource)
                    node.compute(node.cluster().forRemotes()).run(() -> publish(Ignition.localIgnite().binary()));
                else
                    publish(node.binary());

                Collection<UUID> checked = node.compute(node.cluster().forServers())
                    .broadcast((IgniteCallable<UUID>)BinaryMetadataCompatibilityTest::checkServerAndClients);

                assertEquals(2, Set.copyOf(checked).size());
            }
        });
    }

    /** Registers two schemas of a type with an affinity key and an enum without loading user classes. */
    private static void publish(IgniteBinary binary) {
        BinaryObjectBuilderEx person = (BinaryObjectBuilderEx)binary.builder("RuPerson");

        person.affinityFieldName("id");
        person.setField("id", 1).build();
        person.setField("name", "Alice").build();

        binary.registerEnum("RuStatus", Map.of("NEW", 0, "DONE", 1));
    }

    /** Checks the merged fields, the ordered field IDs for each schema ID and the enum ordinals. */
    private static void checkTypes(IgniteBinary binary) {
        BinaryMetadata person = metadata(binary, "RuPerson");

        assertFalse(person.isEnum());
        assertEquals("id", person.affinityKeyFieldName());
        assertEquals(Set.of("id", "name"), person.fieldsMap().keySet());
        assertEquals("int", person.fieldTypeName("id"));
        assertEquals("String", person.fieldTypeName("name"));

        int id = "id".hashCode();
        int name = "name".hashCode();

        assertEquals(id, person.fieldsMap().get("id").fieldId());
        assertEquals(name, person.fieldsMap().get("name").fieldId());

        // Pin the 2.18 schema IDs (FNV-1a over little-endian field IDs) independently of the reader's implementation.
        Map<Integer, List<Integer>> schemas = BinaryUtils.schemasAndFieldsIds(person).stream()
            .collect(Collectors.toMap(schema -> schema.get1(), schema -> Arrays.stream(schema.get2()).boxed().toList()));

        assertEquals(Map.of(0x633403DD, List.of(id), 0x39DCF1F3, List.of(id, name)), schemas);

        BinaryMetadata status = metadata(binary, "RuStatus");

        assertTrue(status.isEnum());
        assertEquals(Map.of("NEW", 0, "DONE", 1), status.enumMap());
    }

    /** Looks up the type by ID without registering it on the reader. */
    private static BinaryMetadata metadata(IgniteBinary binary, String name) {
        int id = binary.typeId(name);
        BinaryTypeImpl type = (BinaryTypeImpl)binary.type(id);

        assertNotNull(name, type);
        assertEquals(name, type.typeName());
        assertEquals(id, type.typeId());

        return type.metadata();
    }

    /** Runs both the server check and the thin client in each server's version-specific JVM. */
    private static UUID checkServerAndClients() {
        Ignite node = Ignition.localIgnite();

        checkTypes(node.binary());

        // Use a fresh metadata cache and a single fixed endpoint for each download.
        for (String addr : Arrays.copyOf(serverAddresses(), 2)) {
            ClientConfiguration clientCfg = new ClientConfiguration().setAddresses(addr)
                .setPartitionAwarenessEnabled(false).setClusterDiscoveryEnabled(false);

            try (IgniteClient client = Ignition.startClient(clientCfg)) {
                checkTypes(client.binary());
            }
        }

        return node.cluster().localNode().id();
    }

    /** {@inheritDoc} */
    @Override protected Collection<String> getJvmParams() {
        return List.of("-XX:TieredStopAtLevel=1", "-XX:ActiveProcessorCount=4", "-Dru.port.offset=" + PORT_OFFSET);
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        dir = Files.createTempDirectory("ignite-binary-metadata-");
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        try {
            stopAllGrids();
        }
        finally {
            if (dir != null)
                U.delete(dir.toFile());

            super.afterTest();
        }
    }
}
