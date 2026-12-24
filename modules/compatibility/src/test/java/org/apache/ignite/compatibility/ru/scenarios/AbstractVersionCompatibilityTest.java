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
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.compatibility.testframework.plugins.TestCompatibilityPluginProvider;
import org.apache.ignite.compatibility.testframework.util.MavenUtils;
import org.apache.ignite.configuration.BinaryConfiguration;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.util.GridJavaProcess;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.logger.java.JavaLogger;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.apache.ignite.testframework.junits.multijvm.IgniteProcessProxy;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;
import static org.junit.Assume.assumeTrue;

/** Runs each side of a compatibility check with its own Ignite classes and runtime libraries. */
public abstract class AbstractVersionCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Port offset shared by the servers and their thin clients. */
    private static final int PORT_OFFSET = Integer.getInteger("ru.port.offset", 200);

    /** Newer build, normally the one running the tests. */
    private final String target = System.getProperty("ru.target.version", VER_STR);

    /** Older build that supplies the reference formats. */
    private final String src = sourceVersion(target);

    /** Test-specific exchange directory, including node work directories reused on persistent restarts. */
    Path dir;

    /** Footer format used on both sides of a persistent restart. */
    boolean compactFooter = BinaryConfiguration.DFLT_COMPACT_FOOTER;

    /** Enables generation of compressed WAL archives for the store check. */
    boolean compactWal;

    /** Returns an explicit compatible source or the latest release of the preceding minor line. */
    private static String sourceVersion(String target) {
        IgniteProductVersion to = IgniteProductVersion.fromString(target);
        String src = System.getProperty("ru.source.version");

        if (src == null || src.isBlank()) {
            IgniteReleasedVersion latest = null;

            for (IgniteReleasedVersion release : IgniteReleasedVersion.values()) {
                IgniteProductVersion ver = release.version();

                if (ver.major() == 2 && ver.minor() == to.minor() - 1
                    && (latest == null || ver.compareToIgnoreTimestamp(latest.version()) > 0))
                    latest = release;
            }

            src = latest == null ? "2." + (to.minor() - 1) + ".0-SNAPSHOT" : latest.toString();
        }

        IgniteProductVersion from = IgniteProductVersion.fromString(src);

        if (from.major() != 2 || to.major() != 2 || from.minor() < 18 || to.minor() - from.minor() > 1
            || from.compareToIgnoreTimestamp(to) >= 0) {
            throw new IllegalArgumentException("Expected 2.18.0 <= X < Y within the same or adjacent Ignite 2 minor versions "
                + "[ru.source.version=" + src + ", ru.target.version=" + target + ']');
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
        try {
            // EOF asks the remaining server to close Ignite and run JVM shutdown hooks, including coverage agents.
            if (rmJvmInstance instanceof IgniteProcessProxy proxy) {
                Process proc = proxy.getProcess().getProcess();

                if (proc.isAlive()) {
                    proc.getOutputStream().close();
                    assertTrue("Timed out stopping " + proxy.name(), proc.waitFor(1, TimeUnit.MINUTES));
                }
            }
        }
        finally {
            stopAllGrids();

            if (dir != null)
                U.delete(dir.toFile());

            super.afterTest();
        }
    }

    /** Runs a check that only needs the selected build's classes, directly in JUnit for the current build. */
    void runStandalone(boolean newer, StandaloneCheck check) throws Exception {
        String ver = newer ? target : src;

        if (useCurrentClasspath(ver) && getJvmParams().stream().noneMatch(arg -> arg.startsWith("-javaagent:"))) {
            check.run(dir, newer);

            return;
        }

        List<String> cmd = new ArrayList<>();

        cmd.add(GridJavaProcess.resolveJavaBin(null));
        cmd.addAll(getProcessProxyJvmArgs(ver));
        cmd.add(AbstractVersionCompatibilityTest.class.getName());
        cmd.addAll(List.of(ver, dir.toString(), Boolean.toString(newer)));
        Files.write(dir.resolve("check"), Marshallers.jdk().marshal(check));

        File output = dir.resolve("standalone.log").toFile();
        Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(output).start();

        try {
            assertTrue("Calculation timed out on " + ver, proc.waitFor(getNodeJoinTimeout(), TimeUnit.MILLISECONDS));

            String diagnostics = Files.readString(output.toPath());

            if (!diagnostics.isBlank())
                log.info(diagnostics);

            assertEquals("Calculation failed on " + ver + ": " + diagnostics, 0, proc.exitValue());
        }
        finally {
            if (proc.isAlive())
                proc.destroyForcibly();
        }
    }

    /** Verifies the classpath and executes a standalone check in the selected JVM. */
    public static void main(String[] args) throws Exception {
        assertEquals(args[0], VER_STR);

        Path dir = Path.of(args[1]);
        StandaloneCheck check = Marshallers.jdk().unmarshal(Files.readAllBytes(dir.resolve("check")), null);

        check.run(dir, Boolean.parseBoolean(args[2]));
    }

    /** Checks that the reader processed exactly the nonempty set written by the other JVM. */
    void transfer(boolean reverse, Mode mode, Probe probe) throws Exception {
        runIsolated(reverse, mode, (node, dir) -> {
            int cnt = probe.run(node, dir, true);

            assertTrue("No samples written", cnt > 0);
            Files.writeString(dir.resolve("count"), Integer.toString(cnt));
        });

        runIsolated(!reverse, mode, (node, dir) -> {
            int cnt = Integer.parseInt(Files.readString(dir.resolve("count")));

            assertEquals("Number of objects read", cnt, probe.run(node, dir, false));
        });
    }

    /** Reads or writes samples with the selected build's serializers. */
    @FunctionalInterface
    interface Probe extends Serializable {
        /** Returns the number of objects written or read. */
        int run(IgniteEx node, Path dir, boolean write) throws Exception;
    }

    /** Runs one side of the check and releases its files and ports before the other build starts. */
    void runIsolated(boolean newer, Mode mode, NodeAction action) throws Exception {
        try {
            runNode(1, newer, mode, action, true);
        }
        finally {
            stopAllGrids();
        }
    }

    /** Starts the old server in upgrade mode and runs the check on the joining server after discovery. */
    void runOnMixedCluster(NodeAction action) throws Exception {
        assumeTrue("Ignite 2.18 and 2.19 use incompatible TCP discovery headers",
            IgniteProductVersion.fromString(src).minor() != 18 || IgniteProductVersion.fromString(target).minor() != 19);

        runNode(1, false, Mode.UPGRADE, null, false);
        runNode(2, true, Mode.IN_MEMORY, action, true);
    }

    /** Starts a server for a thin client of the other build. */
    void startServer(boolean newer, NodeAction action) throws Exception {
        runNode(1, newer, Mode.IN_MEMORY, action, false);
    }

    /** Starts a versioned server and optionally waits for it to release its store. */
    private void runNode(int idx, boolean newer, Mode mode, @Nullable NodeAction action, boolean close) throws Exception {
        String ver = newer ? target : src;

        if (mode == Mode.UPGRADE)
            assumeTrue("Negotiated feature sets require Ignite 2.19 or later", IgniteProductVersion.fromString(src).minor() >= 19);

        NodeConfiguration cfg = new NodeConfiguration(idx, dir, mode == Mode.PDS, compactFooter, compactWal);
        NodeCheck check = new NodeCheck(dir, mode, action, close);
        IgniteProcessProxy proxy = (IgniteProcessProxy)startGrid(idx, ver, cfg, check);

        Path failure = dir.resolve("failure");

        if (Files.exists(failure)) {
            Throwable cause = Marshallers.jdk().unmarshal(Files.readAllBytes(failure), null);

            throw new AssertionError("Compatibility check failed on " + ver, cause);
        }

        if (close) {
            Process proc = proxy.getProcess().getProcess();

            assertTrue("Timed out stopping " + proxy.name(), proc.waitFor(1, TimeUnit.MINUTES));
            assertEquals("Exit code for " + proxy.name(), 0, proc.exitValue());
        }
    }

    /** Returns the address of a specific server so the client cannot silently choose another build. */
    static String address(int idx) {
        return "127.0.0.1:" + (ClientConnectorConfiguration.DFLT_PORT + PORT_OFFSET + idx);
    }

    /** Forces persistent data and metadata to disk before handing the store to another JVM. */
    static void checkpoint(IgniteEx node) throws IgniteCheckedException {
        node.context().cache().context().database().waitForCheckpoint("Compatibility check");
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

        // The thin client and NIO classes were still part of core in 2.18.
        if (IgniteProductVersion.fromString(ver).minor() >= 19) {
            deps.add(new Dependency("thin-client/api", "ignite-thin-client-api", false));
            deps.add(new Dependency("thin-client/impl", "ignite-thin-client-impl", false));
            deps.add(new Dependency("nio", "ignite-nio", false));
        }

        return deps;
    }

    /** Returns whether the running JVM already has the requested build, including any artifact overrides. */
    private boolean useCurrentClasspath(String ver) {
        return VER_STR.equals(ver) && (!ver.equals(target) || System.getProperty("ru.target.classpath", "").isBlank())
            && (!ver.equals(src) || System.getProperties().stringPropertyNames().stream()
                .noneMatch(key -> key.startsWith("ru.source.") && key.endsWith(".jar")));
    }

    /** {@inheritDoc} */
    @Override protected String getProcessClasspath(String ver) throws Exception {
        if (useCurrentClasspath(ver))
            return System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

        String targetCp = ver.equals(target) ? System.getProperty("ru.target.classpath", "") : "";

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
        // The startup closure also performs the check, which may include WAL compaction or defragmentation.
        return Long.getLong("ru.topology.timeout.ms", 120_000L);
    }

    /** Node state required by the format being tested. */
    enum Mode {
        /** Ordinary in-memory node. */
        IN_MEMORY,

        /** In-memory node with real rolling upgrade processing enabled. */
        UPGRADE,

        /** Persistent node with a stable identity across restarts. */
        PDS
    }

    /** Check that runs without a local Ignite server. */
    @FunctionalInterface
    interface StandaloneCheck extends Serializable {
        /** Runs with the selected build's libraries and the shared directory. */
        void run(Path dir, boolean newer) throws Exception;
    }

    /** Performs the version-specific part of a check using a directory shared by the two builds. */
    @FunctionalInterface
    interface NodeAction extends Serializable {
        /** Reads or writes samples in the node's JVM. */
        void run(IgniteEx node, Path dir) throws Exception;
    }

    /** Carries only the serialized action through the compatibility framework's XML closure transport. */
    private static class NodeCheck implements IgniteInClosure<Ignite> {
        /** Shared directory for the samples and any failure reported to the parent. */
        private final String dir;

        /** State to enter before running the check. */
        private final Mode mode;

        /** Java serialization preserves captured method references across JVMs. */
        private final @Nullable byte[] action;

        /** Whether to release the store before returning control to the test. */
        private final boolean close;

        /** Serializes the action without capturing the JUnit test instance. */
        NodeCheck(Path dir, Mode mode, @Nullable NodeAction action, boolean close) throws IgniteCheckedException {
            this.dir = dir.toString();
            this.mode = mode;
            this.close = close;
            this.action = action == null ? null : Marshallers.jdk().marshal(action);
        }

        /** {@inheritDoc} */
        @Override public void apply(Ignite ignite) {
            IgniteEx node = (IgniteEx)ignite;

            try {
                if (mode == Mode.PDS && !node.context().maintenanceRegistry().isMaintenanceMode())
                    node.cluster().state(ClusterState.ACTIVE);

                if (mode == Mode.UPGRADE) {
                    node.context().rollingUpgrade().enableVersionUpgrade();
                    assertTrue(node.context().rollingUpgrade().isVersionUpgradeEnabled());
                }

                if (action != null)
                    Marshallers.jdk().<NodeAction>unmarshal(action, null).run(node, Path.of(dir));
            }
            catch (Throwable e) {
                node.log().error("Compatibility check failed", e);

                try {
                    Files.write(Path.of(dir, "failure"), Marshallers.jdk().marshal(e));
                }
                catch (Exception err) {
                    e.addSuppressed(err);

                    throw new IgniteException(e);
                }
            }
            finally {
                if (close)
                    node.close();
            }
        }
    }

    /** Configures ports and persistent identity independently of the build running at this index. */
    private static class NodeConfiguration implements IgniteInClosure<IgniteConfiguration> {
        /** Index of the discovery and client ports. */
        private final int idx;

        /** Node-specific directory shared across restarts. */
        private final String workDir;

        /** Whether to persist the default data region. */
        private final boolean persistent;

        /** Binary footer format on both builds. */
        private final boolean compactFooter;

        /** Whether to compact archived segments. */
        private final boolean compactWal;

        /** Copies only settings needed by the child process. */
        NodeConfiguration(int idx, Path dir, boolean persistent, boolean compactFooter, boolean compactWal) {
            this.idx = idx;
            workDir = dir.resolve("node-" + idx).toString();
            this.persistent = persistent;
            this.compactFooter = compactFooter;
            this.compactWal = compactWal;
        }

        /** {@inheritDoc} */
        @Override public void apply(IgniteConfiguration cfg) {
            int port = TcpDiscoverySpi.DFLT_PORT + PORT_OFFSET;

            cfg.setConsistentId("server-" + idx);
            cfg.setWorkDirectory(workDir);
            cfg.setGridLogger(new JavaLogger());
            cfg.setLocalHost("127.0.0.1");
            cfg.setBinaryConfiguration(new BinaryConfiguration().setCompactFooter(compactFooter));
            cfg.getSqlConfiguration().setQueryEnginesConfiguration(new IndexingQueryEngineConfiguration());
            cfg.setDiscoverySpi(new TcpDiscoverySpi().setLocalPort(port + idx - 1).setLocalPortRange(0)
                .setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(List.of("127.0.0.1:" + port))));
            cfg.setClientConnectorConfiguration(new ClientConnectorConfiguration()
                .setPort(ClientConnectorConfiguration.DFLT_PORT + PORT_OFFSET + idx).setPortRange(0));
            cfg.setDataStorageConfiguration(new DataStorageConfiguration().setWalSegments(4).setWalSegmentSize(4 << 20)
                .setWalCompactionEnabled(compactWal).setDefaultDataRegionConfiguration(new DataRegionConfiguration()
                    .setInitialSize(64L << 20).setMaxSize(128L << 20).setCheckpointPageBufferSize(64L << 20)
                    .setPersistenceEnabled(persistent)));
            cfg.setPluginProviders(new RealValidationPlugin());
        }
    }

    /** Lets Ignite create the real validation and rolling upgrade processors. */
    private static class RealValidationPlugin extends TestCompatibilityPluginProvider {
        /** {@inheritDoc} */
        @Override public @Nullable Object createComponent(PluginContext ctx, Class cls) {
            return null;
        }
    }
}
