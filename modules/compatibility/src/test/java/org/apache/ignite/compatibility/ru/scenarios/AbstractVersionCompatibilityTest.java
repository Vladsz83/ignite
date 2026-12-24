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

import java.io.File;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.compatibility.testframework.plugins.TestCompatibilityPluginProvider;
import org.apache.ignite.compatibility.testframework.util.MavenUtils;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.logger.java.JavaLogger;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.apache.ignite.testframework.junits.multijvm.IgniteProcessProxy;
import org.jetbrains.annotations.NotNull;

import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;

/** Runs each side of a compatibility check with its own Ignite classes and runtime libraries. */
abstract class AbstractVersionCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** RU tests start at Ignite 2.19 because 2.18 uses an incompatible TCP discovery protocol. */
    private static final int MIN_SOURCE_MINOR = 19;

    /** Discovery port offset for concurrent test runs. */
    private static final int PORT_OFFSET = Integer.getInteger("ru.port.offset", 200);

    /** Newer build, normally the one running the tests. */
    private final String target = System.getProperty("ru.target.version", VER_STR);

    /** Older build that supplies the reference formats. */
    private final String src = sourceVersion(target);

    /** Exchange directory shared by the isolated nodes. */
    private Path dir;

    /** Returns an explicit compatible source or the latest release of the preceding minor line. */
    private static String sourceVersion(String target) {
        IgniteProductVersion to = IgniteProductVersion.fromString(target);
        String src = System.getProperty("ru.source.version");

        if (src == null || src.isBlank()) {
            if (to.major() != 2 || to.minor() <= MIN_SOURCE_MINOR) {
                throw new IllegalArgumentException("No supported previous minor version for " + target
                    + "; specify ru.source.version >= 2." + MIN_SOURCE_MINOR + ".0 and a newer ru.target.version");
            }

            src = Arrays.stream(IgniteReleasedVersion.values())
                .filter(rel -> rel.version().major() == 2 && rel.version().minor() == to.minor() - 1)
                .max((a, b) -> a.version().compareToIgnoreTimestamp(b.version()))
                .map(IgniteReleasedVersion::toString)
                .orElse("2." + (to.minor() - 1) + ".0-SNAPSHOT");
        }

        IgniteProductVersion from = IgniteProductVersion.fromString(src);

        if (from.major() != 2 || to.major() != 2 || from.minor() < MIN_SOURCE_MINOR || to.minor() - from.minor() > 1
            || from.compareToIgnoreTimestamp(to) >= 0) {
            throw new IllegalArgumentException("Expected 2." + MIN_SOURCE_MINOR + ".0 <= X < Y within the same or adjacent "
                + "Ignite 2 minor versions [ru.source.version=" + src + ", ru.target.version=" + target + ']');
        }

        return src;
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        dir = Files.createTempDirectory("ignite-compatibility-");
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        if (dir != null)
            U.delete(dir.toFile());

        super.afterTest();
    }

    /** Runs one side of the check and releases its files and ports before the other build starts. */
    protected final void runIsolated(boolean newer, NodeAction action) throws Exception {
        String ver = newer ? target : src;

        try {
            IgniteProcessProxy proxy = (IgniteProcessProxy)startGrid(1, ver, new NodeConfiguration(dir), new NodeCheck(dir, action));

            Process proc = proxy.getProcess().getProcess();

            assertTrue("Timed out stopping " + proxy.name(), proc.waitFor(1, TimeUnit.MINUTES));
            assertEquals("Exit code for " + proxy.name(), 0, proc.exitValue());

            Path failure = dir.resolve("failure");

            if (Files.exists(failure))
                fail("Compatibility check failed on " + ver + ": " + Files.readString(failure));
        }
        finally {
            stopAllGrids();
        }
    }

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        deps.add(new Dependency("spring", "ignite-spring", false));
        deps.add(new Dependency("indexing", "ignite-indexing", false));
        deps.add(new Dependency("calcite", "ignite-calcite", false));
        deps.add(new Dependency("commons", "ignite-commons", false));
        deps.add(new Dependency("binary/api", "ignite-binary-api", false));
        deps.add(new Dependency("binary/impl", "ignite-binary-impl", false));
        deps.add(new Dependency("unsafe", "ignite-grid-unsafe", false));

        deps.add(new Dependency("thin-client/api", "ignite-thin-client-api", false));
        deps.add(new Dependency("thin-client/impl", "ignite-thin-client-impl", false));
        deps.add(new Dependency("nio", "ignite-nio", false));

        return deps;
    }

    /** {@inheritDoc} */
    @Override protected String getProcessClasspath(String ver) throws Exception {
        String targetCp = ver.equals(target) ? System.getProperty("ru.target.classpath", "") : "";
        boolean customSrc = ver.equals(src) && System.getProperties().stringPropertyNames().stream()
            .anyMatch(key -> key.startsWith("ru.source.") && key.endsWith(".jar"));

        if (VER_STR.equals(ver) && targetCp.isBlank() && !customSrc)
            return System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

        if (targetCp.isBlank()) {
            List<String> modules = getDependencies(ver).stream().filter(dep -> dep.classifier() == null && dep.version() == null)
                .map(Dependency::artifactId).toList();

            // Load the node's runtime libraries (notably Calcite) before the test runner's dependencies.
            return MavenUtils.runtimeClasspath(ver, modules) + File.pathSeparator + super.getProcessClasspath(ver);
        }

        List<String> paths = new ArrayList<>();

        for (String path : targetCp.split(Pattern.quote(File.pathSeparator))) {
            if (!new File(path).exists())
                throw new IllegalArgumentException("Target classpath entry does not exist: " + path);

            paths.add(path);
        }

        paths.add(new File(IgniteProcessProxy.class.getProtectionDomain().getCodeSource().getLocation().toURI()).getPath());
        paths.addAll(inheritedClasspath(getExcluded(ver, getDependencies(ver))));

        return String.join(File.pathSeparator, paths);
    }

    /** {@inheritDoc} */
    @Override protected String dependencyPath(String ver, Dependency dep) throws Exception {
        if (ver.equals(src) && dep.classifier() == null && dep.artifactId().startsWith("ignite-")) {
            String path = System.getProperty("ru.source." + dep.artifactId().substring("ignite-".length()) + ".jar");

            if (path != null && !new File(path).isFile())
                throw new IllegalArgumentException("Missing source artifact: " + path);

            if (path != null)
                return path;
        }

        return super.dependencyPath(ver, dep);
    }

    /** {@inheritDoc} */
    @Override protected Collection<String> getJvmParams() {
        return List.of("-XX:TieredStopAtLevel=1", "-XX:ActiveProcessorCount=4", "-Dru.port.offset=" + PORT_OFFSET);
    }

    /** {@inheritDoc} */
    @Override protected long getNodeJoinTimeout() {
        return Long.getLong("ru.topology.timeout.ms", 120_000L);
    }

    /** Performs the version-specific part of a check using a directory shared by the two builds. */
    @FunctionalInterface
    protected interface NodeAction extends Serializable {
        /** Runs with the node's product classes and the shared directory. */
        void run(IgniteEx node, Path dir) throws Exception;
    }

    /** Wraps the action in a byte array so the runner's XML transport never has to reconstruct a lambda or method reference. */
    private static final class NodeCheck implements IgniteInClosure<Ignite> {
        /** Shared directory for the samples and any failure reported to the parent. */
        private final String dir;

        /** Action deserialized with the child JVM's Ignite classes. */
        private final byte[] action;

        /** Serializes the action without capturing the JUnit test instance. */
        private NodeCheck(Path dir, NodeAction action) throws IgniteCheckedException {
            this.dir = dir.toString();
            this.action = Marshallers.jdk().marshal(action);
        }

        /** {@inheritDoc} */
        @Override public void apply(Ignite ignite) {
            IgniteEx node = (IgniteEx)ignite;

            try {
                assertTrue("Rolling upgrade must be enabled", node.context().rollingUpgrade().isVersionUpgradeEnabled());

                Marshallers.jdk().<NodeAction>unmarshal(action, null).run(node, Path.of(dir));
            }
            catch (Throwable e) {
                node.log().error("Compatibility check failed", e);

                try {
                    // Exceptions from the other build may not be loadable in the parent JVM.
                    Files.writeString(Path.of(dir, "failure"), X.getFullStackTrace(e));
                }
                catch (Exception err) {
                    e.addSuppressed(err);

                    throw new IgniteException(e);
                }
            }
            finally {
                node.close();
            }
        }
    }

    /** Configures one isolated in-memory server. */
    private static final class NodeConfiguration implements IgniteInClosure<IgniteConfiguration> {
        /** Node-specific directory shared across restarts. */
        private final String workDir;

        /** Copies only settings needed by the child process. */
        private NodeConfiguration(Path dir) {
            workDir = dir.resolve("node").toString();
        }

        /** {@inheritDoc} */
        @Override public void apply(IgniteConfiguration cfg) {
            int port = TcpDiscoverySpi.DFLT_PORT + PORT_OFFSET;

            cfg.setConsistentId("server");
            cfg.setWorkDirectory(workDir);
            cfg.setGridLogger(new JavaLogger());
            cfg.setLocalHost("127.0.0.1");
            cfg.getSqlConfiguration().setQueryEnginesConfiguration(new IndexingQueryEngineConfiguration());
            cfg.setDiscoverySpi(new TcpDiscoverySpi().setLocalPort(port).setLocalPortRange(0)
                .setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(List.of("127.0.0.1:" + port))));
            cfg.setClientConnectorConfiguration(null);
            cfg.setDataStorageConfiguration(new DataStorageConfiguration().setDefaultDataRegionConfiguration(
                new DataRegionConfiguration().setInitialSize(64L << 20).setMaxSize(128L << 20)));

            // The default compatibility provider bypasses version checks. Opt into the real RU processor at startup.
            cfg.setPluginProviders(new TestCompatibilityPluginProvider(true));
        }
    }
}
