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

package org.apache.ignite.compatibility.testsuites;

import org.apache.ignite.compatibility.ru.scenarios.IgniteDataTransferObjectCompatibilityTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

/**
 * Checks that each Ignite build can read data transfer objects written by the other in rolling upgrade mode.
 * <p>
 * This suite requires Ignite 2.19.0 or later because 2.18 and 2.19 cannot form a mixed cluster over TCP discovery.
 * Even when nodes run sequentially, 2.18 lacks the command initiator header required by {@code VisorTaskArgument} since 2.19.
 * <p>
 * Set {@code ru.source.version} and {@code ru.target.version} to select a pair within one or adjacent minor versions.
 * By default the suite compares the previous minor release (or its branch snapshot) with the current build.
 */
@RunWith(Suite.class)
@Suite.SuiteClasses(IgniteDataTransferObjectCompatibilityTest.class)
public class IgniteRollingUpgradeCompatibilityTestSuite {
}
