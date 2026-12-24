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

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.primitives.Primitives;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.internal.commandline.ArgumentParser;
import org.apache.ignite.internal.commandline.argument.parser.CLIArgument;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.api.Positional;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.logger.NullLogger;
import org.apache.ignite.testframework.GridTestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;

/** Source scripts must remain valid on the target build. */
public class CommandFormatCompatibilityTest extends AbstractWireCompatibilityTest {
    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        deps.add(new Dependency("control-utility", "ignite-control-utility", false));

        return deps;
    }

    /** Check argument removal, position, type narrowing and new mandatory parameters. */
    @Test
    public void testOldScripts() throws Exception {
        runStandalone(false, CommandFormatCompatibilityTest::compare);
        runStandalone(true, CommandFormatCompatibilityTest::compare);
    }

    /** Captures the CLI schema without a server and checks old command paths with the target CLI parser. */
    private static void compare(Path dir, boolean newer) throws Exception {
        Map<String, CommandSchema> schema = new TreeMap<>();
        IgniteCommandRegistry registry = new IgniteCommandRegistry();
        ArgumentParser parser = new ArgumentParser(new NullLogger(), registry, null);
        List<CLIArgument<?>> common = GridTestUtils.getFieldValue(parser, "common");
        Map<String, Arg> options = new TreeMap<>();

        for (CLIArgument<?> arg : common)
            options.put(arg.name(), argument(arg.type(), arg.optional()));

        commands().forEach((name, cls) -> {
            Map<String, Arg> args = new TreeMap<>(options);
            List<Field> positions = new ArrayList<>();
            List<Group> grps = new ArrayList<>();

            CommandUtils.visitCommandParams(cls, positions::add,
                fld -> args.put(key(fld, positions), argument(fld.getType(), fld.getAnnotation(Argument.class).optional())),
                (grp, fields) -> {
                    for (Field fld : fields) {
                        if (fld.isAnnotationPresent(Positional.class))
                            positions.add(fld);

                        args.put(key(fld, positions), argument(fld.getType(), true));
                    }

                    Set<String> members = fields.stream().map(fld -> key(fld, positions)).collect(Collectors.toSet());

                    grps.add(new Group(members, grp.optional(), grp.onlyOneOf()));
                });

            for (Field fld : positions)
                args.putIfAbsent(key(fld, positions), argument(fld.getType(), fld.getAnnotation(Argument.class).optional()));

            schema.put(name, new CommandSchema(args, positions.stream().map(Field::getName).toList(), grps));
        });

        JSON.writerWithDefaultPrettyPrinter().writeValue(dir.resolve(newer ? "target.json" : "source.json").toFile(), schema);

        assertFalse(schema.isEmpty());

        if (!newer)
            return;

        Map<String, CommandSchema> old = JSON.readValue(dir.resolve("source.json").toFile(), new TypeReference<>() {});
        List<String> errors = new ArrayList<>();

        X.println("[Compatibility] Commands added in target: " + schema.keySet().stream().filter(k -> !old.containsKey(k)).toList());

        old.forEach((cmd, prev) -> {
            CommandSchema cur = schema.get(cmd);

            if (cur == null) {
                errors.add("Removed command: " + cmd);

                return;
            }

            // The real CLI must also resolve the old spelling to an executable command and consume every path component.
            List<String> tokens = new ArrayList<>(List.of(cmd.split(" ")));

            new ArgumentParser(new NullLogger(), registry, null) {
                void resolve() {
                    findCommand(tokens.iterator());
                }
            }.resolve();

            assertTrue(cmd + ": unrecognized subcommand " + tokens, tokens.isEmpty());

            for (int i = 0; i < prev.positions.size(); i++) {
                int idx = cur.positions.indexOf(prev.positions.get(i));

                if (idx >= 0 && idx != i)
                    errors.add(cmd + ": positional argument moved " + prev.positions.get(i) + " from " + i + " to " + idx);
            }

            prev.args.forEach((name, arg) -> {
                Arg next = cur.args.get(name);

                if (next == null || !compatible(arg.type, next.type) || !next.values.containsAll(arg.values))
                    errors.add(cmd + ' ' + name + ": " + arg + " -> " + next);
            });

            cur.args.forEach((name, arg) -> {
                if (!arg.optional && !prev.requiresOneOf(Set.of(name)))
                    errors.add("New mandatory argument: " + cmd + ' ' + name);
            });

            for (Group grp : cur.groups) {
                if (!grp.optional && !prev.requiresOneOf(grp.members))
                    errors.add(cmd + ": new mandatory group " + grp.members);

                if (grp.exclusive) {
                    Set<String> commonArgs = grp.members.stream().filter(prev.args::containsKey).collect(Collectors.toSet());

                    if (commonArgs.size() > 1 && prev.groups.stream().noneMatch(g -> g.exclusive && g.members.containsAll(commonArgs)))
                        errors.add(cmd + ": arguments became mutually exclusive " + commonArgs);
                }
            }
        });

        verify(errors, old.size());
    }

    /** Identifies positional arguments by index because scripts do not contain their Java field names. */
    private static String key(Field fld, List<Field> positions) {
        return fld.isAnnotationPresent(Positional.class) ? "#" + positions.indexOf(fld)
            : CommandUtils.toFormattedFieldName(fld).toLowerCase(Locale.ROOT);
    }

    /** The parser accepts the same scalar literals for primitive and boxed arguments. */
    private static Arg argument(Class<?> type, boolean optional) {
        Class<?> component = type.isArray() ? type.getComponentType() : type;
        Set<String> values = component.isEnum() ? Arrays.stream(component.getEnumConstants())
            .map(val -> ((Enum<?>)val).name()).collect(Collectors.toSet()) : Set.of();

        return new Arg(Primitives.unwrap(component).getName() + (type.isArray() ? "[]" : ""), optional, values);
    }

    /** Integral types can be widened without invalidating existing input. */
    private static boolean compatible(String from, String to) {
        if (from.endsWith("[]") && to.endsWith("[]"))
            return compatible(from.substring(0, from.length() - 2), to.substring(0, to.length() - 2));

        List<String> widths = List.of("byte", "short", "int", "long");

        return from.equals(to) || widths.contains(from) && widths.indexOf(from) < widths.indexOf(to)
            || from.equals("float") && to.equals("double");
    }

    /** A required argument must be present before the CLI can apply any field initializers. */
    private record Arg(String type, boolean optional, Set<String> values) {}

    /** Argument group constraints enforced by CommandUtils.argument. */
    private record Group(Set<String> members, boolean optional, boolean exclusive) {}

    /** Options and positional arguments accepted by a single command. */
    private record CommandSchema(Map<String, Arg> args, List<String> positions, List<Group> groups) {
        /** @return Whether every previously valid invocation already supplies a member of this set. */
        boolean requiresOneOf(Set<String> names) {
            return names.stream().anyMatch(name -> args.containsKey(name) && !args.get(name).optional)
                || groups.stream().anyMatch(grp -> !grp.optional && names.containsAll(grp.members));
        }
    }
}
