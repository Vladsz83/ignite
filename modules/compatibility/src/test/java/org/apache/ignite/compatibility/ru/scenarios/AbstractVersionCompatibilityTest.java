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
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.compatibility.testframework.util.MavenUtils;
import org.apache.ignite.internal.IgniteComponentType;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.testframework.junits.multijvm.IgniteProcessProxy;
import org.jetbrains.annotations.NotNull;

import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;

/** Runs each version with its own Ignite modules and runtime dependencies. */
abstract class AbstractVersionCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Versions and startup timeout selected by the scenario before starting its first node. */
    protected RollingUpgradeConfig cfg;

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        // The Spring deployment helper calls internal methods of the node's core.
        deps.add(new Dependency("spring", "ignite-spring", false));
        deps.add(new Dependency("indexing", "ignite-indexing", false));
        deps.add(new Dependency("calcite", "ignite-calcite", false));

        deps.add(new Dependency("commons", "ignite-commons", false));
        deps.add(new Dependency("binary/api", "ignite-binary-api", false));
        deps.add(new Dependency("binary/impl", "ignite-binary-impl", false));
        deps.add(new Dependency("unsafe", "ignite-grid-unsafe", false));

        // In 2.18 the thin client and NIO still ship in ignite-core.
        if (IgniteProductVersion.fromString(ver).minor() >= 19) {
            deps.add(new Dependency("thin-client/api", "ignite-thin-client-api", false));
            deps.add(new Dependency("thin-client/impl", "ignite-thin-client-impl", false));
            deps.add(new Dependency("nio", "ignite-nio", false));
        }

        return deps;
    }

    /** {@inheritDoc} */
    @Override protected String getProcessClasspath(String ver) throws Exception {
        String targetCp = ver.equals(cfg.target()) ? System.getProperty("ru.target.classpath", "") : "";

        if (targetCp.isBlank()) {
            if (VER_STR.equals(ver) && (!ver.equals(cfg.source()) || System.getProperties().stringPropertyNames().stream()
                .noneMatch(key -> key.startsWith("ru.source.") && key.endsWith(".jar")))) {
                String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

                // A combined run may exclude Calcite from Surefire to preserve H2 as the default for other tests.
                if (!IgniteComponentType.QUERY_ENGINE.inClassPath())
                    cp += File.pathSeparator + dependencyPath(ver, new Dependency("calcite", "ignite-calcite", false));

                return cp;
            }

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
        if (ver.equals(cfg.source()) && dep.classifier() == null && dep.artifactId().startsWith("ignite-")) {
            String path = System.getProperty("ru.source." + dep.artifactId().substring("ignite-".length()) + ".jar");

            if (path != null && !new File(path).isFile())
                throw new IllegalArgumentException("Missing source artifact: " + path);

            if (path != null)
                return path;
        }

        return super.dependencyPath(ver, dep);
    }

    /** {@inheritDoc} */
    @Override protected long getNodeJoinTimeout() {
        return cfg.timeout();
    }
}
