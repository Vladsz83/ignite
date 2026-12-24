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

import org.apache.ignite.compatibility.ru.scenarios.AffinityCompatibilityTest;
import org.apache.ignite.compatibility.ru.scenarios.BinaryMarshallerCompatibilityTest;
import org.apache.ignite.compatibility.ru.scenarios.BinaryMetadataCompatibilityTest;
import org.apache.ignite.compatibility.ru.scenarios.CommandFormatCompatibilityTest;
import org.apache.ignite.compatibility.ru.scenarios.CommunicationMessageCompatibilityTest;
import org.apache.ignite.compatibility.ru.scenarios.IgniteDataTransferObjectCompatibilityTest;
import org.apache.ignite.compatibility.ru.scenarios.PersistentStoreCompatibilityTest;
import org.apache.ignite.compatibility.ru.scenarios.WalRecordCompatibilityTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

/**
 * Checks wire formats, partition assignments and persistent files across two Ignite builds.
 * Set {@code ru.source.version} and {@code ru.target.version} to select a pair within one or adjacent minor versions.
 * By default the suite compares the previous minor release (or its branch snapshot) with the current build.
 */
@RunWith(Suite.class)
@Suite.SuiteClasses({
    CommunicationMessageCompatibilityTest.class,
    IgniteDataTransferObjectCompatibilityTest.class,
    WalRecordCompatibilityTest.class,
    BinaryMetadataCompatibilityTest.class,
    CommandFormatCompatibilityTest.class,
    AffinityCompatibilityTest.class,
    BinaryMarshallerCompatibilityTest.class,
    PersistentStoreCompatibilityTest.class
})
public class IgniteRollingUpgradeCompatibilityTestSuite {
}
