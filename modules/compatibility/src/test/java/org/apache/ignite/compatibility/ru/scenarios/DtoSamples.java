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

import java.io.Externalizable;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import com.fasterxml.jackson.databind.ObjectMapper;
import javassist.ClassPool;
import javassist.CtField;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.binary.BinaryFieldMetadata;
import org.apache.ignite.internal.binary.BinaryMetadata;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.cache.PartitionKey;
import org.apache.ignite.internal.management.cache.ValidateIndexesTaskResult.NodeInfo;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheMetricsSnapshot;
import org.apache.ignite.internal.processors.cache.persistence.partstate.GroupPartitionId;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotMetadata;
import org.apache.ignite.internal.processors.cache.verify.IdleVerifyUtility.VerifyPartitionContext;
import org.apache.ignite.internal.processors.cache.verify.PartitionHashRecord;
import org.apache.ignite.internal.processors.cache.verify.TransactionsHashRecord;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cluster.CacheMetricsMessage;
import org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteCoreFeatureSet;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteFeature;
import org.apache.ignite.internal.util.typedef.T3;
import org.apache.ignite.internal.util.typedef.T5;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteUuid;
import org.apache.ignite.testframework.GridTestUtils;
import org.jetbrains.annotations.Nullable;

import static org.junit.Assert.assertTrue;

/** Populates DTO samples and snapshots their logical field values. */
final class DtoSamples {
    /** JSON is used only for the reference values, never to decode the wire data. */
    private static final ObjectMapper JSON = new ObjectMapper();

    /** Seven bits distinguish up to 127 field positions; the last pass clears their boolean flags. */
    static final int VARIANTS = 8;

    /**
     * {@code CacheMetricsSnapshotSerializer} writes only a subset of its backing {@link CacheMetricsMessage}.
     * Keep this list in sync with that serializer: the message's own {@code @Order} fields describe a different protocol.
     */
    private static final String[] METRICS = ("cacheGets cachePuts cacheHits cacheMisses cacheTxCommits cacheTxRollbacks cacheEvictions "
        + "cacheRemovals averagePutTime averageGetTime averageRemoveTime averageTxCommitTime averageTxRollbackTime offHeapGets "
        + "offHeapPuts offHeapRemovals offHeapEvictions offHeapHits offHeapMisses offHeapEntriesCount heapEntriesCount "
        + "offHeapPrimaryEntriesCount offHeapBackupEntriesCount offHeapAllocatedSize dhtEvictQueueCurrentSize txThreadMapSize "
        + "txXidMapSize txCommitQueueSize txPrepareQueueSize txStartVersionCountsSize txCommittedVersionsSize txRolledbackVersionsSize "
        + "txDhtThreadMapSize txDhtXidMapSize txDhtCommitQueueSize txDhtPrepareQueueSize txDhtStartVersionCountsSize "
        + "txDhtCommittedVersionsSize txDhtRolledbackVersionsSize writeBehindTotalCriticalOverflowCount writeBehindCriticalOverflowCount "
        + "writeBehindErrorRetryCount totalPartitionsCount rebalancingPartitionsCount keysToRebalanceLeft rebalancingBytesRate "
        + "rebalancingKeysRate rebalancedKeys estimatedRebalancingKeys rebalancingStartTime rebalanceFinishTime "
        + "rebalanceClearingPartitionsLeft entryProcessorPuts entryProcessorAverageInvocationTime entryProcessorInvocations "
        + "entryProcessorMaxInvocationTime entryProcessorMinInvocationTime entryProcessorReadOnlyInvocations entryProcessorHitPercentage "
        + "entryProcessorHits entryProcessorMisses entryProcessorMissPercentage entryProcessorRemovals cacheSize empty size keySize "
        + "txKeyCollisions indexBuildPartitionsLeftCount").split(" ");

    /** Types on the current sample path, used to stop recursive DTO declarations. */
    private final Set<Class<?>> path = new HashSet<>();

    /** Reuses the snapshot taken while filling each nested DTO, even if two DTOs compare equal. */
    private final Map<Object, Map<String, Object>> nested = new IdentityHashMap<>();

    /** Features of the original initiator, independent of the serializer's operation context. */
    private final IgniteCoreFeatureSet features;

    /** Selects a distinct set of values for each pass. */
    private final int variant;

    /** Keeps the sample state local to one object graph. */
    private DtoSamples(IgniteCoreFeatureSet features, int variant) {
        this.features = features;
        this.variant = variant;
    }

    /** Captures the payload as JSON. A non-null variant populates a new sample before taking the snapshot. */
    static String snapshot(Object obj, IgniteCoreFeatureSet features, @Nullable Integer variant) throws Exception {
        if (!(obj instanceof CacheMetricsSnapshot))
            return JSON.writeValueAsString(new DtoSamples(features, variant == null ? 0 : variant).fields(obj, variant != null, 0));

        CacheMetricsMessage msg = GridTestUtils.getFieldValue(obj, "m");
        Map<String, Object> vals = new LinkedHashMap<>();

        for (String name : METRICS) {
            Method getter = CacheMetricsMessage.class.getMethod(name);

            if (variant != null) {
                Class<?> type = getter.getReturnType();

                CacheMetricsMessage.class.getMethod(name, type).invoke(msg, sample(type, vals.size() + variant + 1));
            }

            vals.put(name, getter.invoke(msg));
        }

        return JSON.writeValueAsString(vals);
    }

    /**
     * Reads {@link Order} from bytecode because Java reflection cannot see CLASS-retained annotations.
     * Evaluates the gates independently so a bug in the serializer's field selection cannot change the expected JSON.
     */
    private List<Field> payloadFields(Class<?> cls) throws Exception {
        List<Field> flds = new ArrayList<>();
        boolean ordered = false;

        for (CtField field : ClassPool.getDefault().get(cls.getName()).getDeclaredFields()) {
            Order order = (Order)field.getAnnotation(Order.class);

            if (order == null)
                continue;

            ordered = true;

            boolean introduced = !order.introducedBy().isEmpty();
            String gate = introduced ? order.introducedBy() : order.deprecatedBy();

            if (!gate.isEmpty()) {
                IgniteFeature feature = (IgniteFeature)CoreFeatureRegistry.class.getField(gate).get(null);

                if (features.contains(feature.id()) != introduced)
                    continue;
            }

            flds.add(cls.getDeclaredField(field.getName()));
        }

        // DTOs with hand-written serializers, such as DistributedMetaStorageHistoryItem, may have no @Order at all.
        // An annotated class can legitimately have no fields left after applying the initiator's feature gates.
        if (!ordered && Externalizable.class.isAssignableFrom(cls)) {
            for (Field fld : cls.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()) && !Modifier.isTransient(fld.getModifiers()) && !fld.isSynthetic())
                    flds.add(fld);
            }
        }

        return flds;
    }

    /** Uses the enclosing field's position to distinguish sibling DTOs of the same type, e.g. JDBC key and value fields. */
    private Map<String, Object> fields(Object obj, boolean populate, int parent) throws Exception {
        Map<String, Object> vals = new TreeMap<>();
        Map<String, Class<?>> owners = new LinkedHashMap<>();

        vals.put("@class", obj.getClass().getName());

        for (Class<?> cls = obj.getClass(); cls != Object.class; cls = cls.getSuperclass()) {
            for (Field fld : payloadFields(cls)) {
                fld.setAccessible(true);

                if (populate && !Modifier.isFinal(fld.getModifiers())) {
                    Type type = fld.getGenericType();
                    Object val = type == boolean.class || type == Boolean.class
                        ? flagValue(vals.size(), variant, parent) : sampleValue(type, parent + vals.size() + variant);

                    fld.set(obj, val);
                }

                // A field may move between a base DTO and its subclass without changing its wire representation.
                String name = fld.getName();
                Class<?> first = owners.putIfAbsent(name, cls);

                if (first != null && vals.containsKey(name))
                    vals.put(first.getName() + '.' + name, vals.remove(name));

                vals.put(first == null ? name : cls.getName() + '.' + name, value(fld.get(obj)));
            }
        }

        return vals;
    }

    /** Returns the logical payload without relying on version-specific getters discovered by Jackson. */
    private @Nullable Object value(@Nullable Object val) throws Exception {
        if (val instanceof PartitionKey key)
            return List.of(key.groupId(), key.partitionId(), key.groupName());
        if (val instanceof SnapshotMetadata meta) {
            Map<Integer, List<Integer>> parts = new TreeMap<>();

            meta.partitions().forEach((grp, ids) -> parts.put(grp, ids.stream().sorted().toList()));

            return List.of(meta.requestId(), meta.snapshotName(), meta.snapshotTime(), meta.consistentId(), meta.folderName(),
                meta.pageSize(), meta.cacheGroupIds(), meta.baselineNodes().stream().sorted().toList(), parts,
                meta.compressPartitions(), meta.hasCompressedGroups(),
                meta.cacheGroupIds().stream().filter(meta::isGroupWithCompression).toList(), meta.onlyPrimary(), meta.dump());
        }
        if (val instanceof PartitionHashRecord rec) {
            // Java serialization carries the ID and counter themselves. Their @Order byte arrays are transient.
            return List.of(value(rec.partitionKey()), rec.isPrimary(), rec.consistentId(), rec.partitionHash(),
                rec.partitionVersionsHash(), rec.updateCounter(), rec.size(), rec.partitionState(), rec.compactFooterKeys(),
                rec.noCompactFooterKeys(), rec.binaryKeys(), rec.regularKeys(), rec.hasExpiringEntries());
        }
        if (val instanceof TransactionsHashRecord rec)
            return List.of(rec.localConsistentId(), rec.remoteConsistentId(), rec.transactionHash());
        if (val instanceof ClusterNode node)
            return List.of(node.id(), node.consistentId());
        if (val instanceof NodeInfo node)
            return List.of(node.id(), node.consistentId());
        if (val instanceof BinaryMetadata meta) {
            Map<String, List<Integer>> flds = new TreeMap<>();

            meta.fieldsMap().forEach((name, fld) -> flds.put(name, List.of(fld.typeId(), fld.fieldId())));

            Object details = meta.isEnum() ? meta.enumMap() : meta.affinityKeyFieldName();

            return List.of(meta.typeId(), meta.typeName(), meta.isEnum(), flds, details);
        }
        if (val instanceof IgniteBiTuple<?, ?> pair)
            return List.of(pair.get1(), pair.get2());
        if (val instanceof T3<?, ?, ?> t)
            return List.of(t.get1(), t.get2(), t.get3());
        if (val instanceof T5<?, ?, ?, ?, ?> t)
            return List.of(t.get1(), t.get2(), t.get3(), t.get4(), t.get5());
        if (val instanceof Exception err)
            return List.of(err.getClass().getName(), err.getMessage());

        if (val instanceof IgniteUuid)
            return val.toString();

        if (val instanceof AffinityTopologyVersion ver)
            return List.of(ver.topologyVersion(), ver.minorTopologyVersion());

        if (val instanceof GridCacheVersion ver)
            return List.of(ver.topologyVersion(), ver.nodeOrderAndDrIdRaw(), ver.order());

        if (val instanceof Externalizable) {
            Map<String, Object> snapshot = nested.get(val);

            return snapshot == null ? fields(val, false, 0) : snapshot;
        }

        if (val instanceof Map<?, ?> map) {
            Map<String, Object> res = new TreeMap<>();

            for (Map.Entry<?, ?> entry : map.entrySet()) {
                String key = JSON.writeValueAsString(value(entry.getKey()));

                if (res.containsKey(key))
                    throw new IllegalArgumentException("Duplicate JSON key: " + key);

                res.put(key, value(entry.getValue()));
            }

            return res;
        }

        if (val instanceof Set<?> set) {
            List<String> items = new ArrayList<>(set.size());

            for (Object item : set)
                items.add(JSON.writeValueAsString(value(item)));

            items.sort(null);

            return items;
        }

        if (val instanceof Collection<?> col)
            return value(col.toArray());

        if (val instanceof Object[] arr) {
            List<Object> res = new ArrayList<>();

            for (Object item : arr)
                res.add(value(item));

            return res;
        }

        return val;
    }

    /** Builds a sample from the declared generic type on the sending build. */
    private Object sampleValue(Type type, int n) throws Exception {
        if (type instanceof TypeVariable<?> paramType && paramType.getBounds()[0] == Object.class)
            return "payload-" + n;

        if (type instanceof WildcardType wildcard && wildcard.getUpperBounds()[0] == Object.class)
            return "item-" + n;

        int size = 1 + (variant & 1);

        if (type instanceof ParameterizedType param) {
            Type[] args = param.getActualTypeArguments();
            Class<?> raw = (Class<?>)param.getRawType();

            if (raw == T3.class || raw == T5.class || raw == IgniteBiTuple.class) {
                Object[] items = new Object[args.length];

                for (int i = 0; i < items.length; i++)
                    items[i] = sampleValue(args[i], n + i);

                if (raw == T3.class)
                    return new T3<>(items[0], items[1], items[2]);
                if (raw == T5.class)
                    return new T5<>(items[0], items[1], items[2], items[3], items[4]);

                return new IgniteBiTuple<>(items[0], items[1]);
            }

            if (Collection.class.isAssignableFrom(raw)) {
                Collection<Object> col = Set.class.isAssignableFrom(raw) ? new HashSet<>() : new ArrayList<>();

                for (int i = 0; i < size; i++)
                    col.add(sampleValue(args[0], n + i));

                return col;
            }
            else if (Map.class.isAssignableFrom(raw) && args.length == 2) {
                Map<Object, Object> map = raw == TreeMap.class ? new TreeMap<>() : new LinkedHashMap<>();

                // An isolated node supplies just one distinct ClusterNode key.
                if (args[0] == ClusterNode.class)
                    size = 1;

                for (int i = 0; i < size; i++)
                    map.put(sampleValue(args[0], n + i), sampleValue(args[1], n + i + 1));

                return map;
            }
        }

        if (!(type instanceof Class<?> cls))
            throw new IllegalArgumentException("Unsupported sample type: " + type);

        if (cls == Throwable.class || cls == Exception.class)
            return new IllegalStateException("error-" + n);
        if (cls == IgniteException.class)
            return new IgniteException("error-" + n);
        if (cls == ClusterNode.class)
            return Ignition.allGrids().get(0).cluster().localNode();
        if (cls == BinaryMetadata.class) {
            if ((variant & 1) != 0)
                return new BinaryMetadata(n, "enum-" + n, null, null, true, Map.of("first", 0, "second", 1));

            return new BinaryMetadata(n, "type-" + n, Map.of("key", new BinaryFieldMetadata(3, n + 1)), "key", false, null);
        }
        if (cls == NodeInfo.class) {
            Constructor<NodeInfo> ctor = NodeInfo.class.getDeclaredConstructor(UUID.class, Object.class);

            ctor.setAccessible(true);

            return ctor.newInstance(new UUID(n, n), "node-" + n);
        }
        if (cls == PartitionKey.class)
            return new PartitionKey(n, n + 1, "group-" + n);
        if (cls == TransactionsHashRecord.class)
            return new TransactionsHashRecord("local-" + n, "remote-" + n, n);
        if (cls == PartitionHashRecord.class) {
            VerifyPartitionContext ctx = new VerifyPartitionContext();

            ctx.partHash = n + 1;
            ctx.partVerHash = n + 2;
            ctx.cf = n + 3;
            ctx.noCf = n + 4;
            ctx.binary = n + 5;
            ctx.regular = n + 6;

            PartitionHashRecord rec = new PartitionHashRecord(new PartitionKey(n, n + 1, "group-" + n), (variant & 1) == 0,
                "owner-" + n, (long)n + 7, n + 8L, PartitionHashRecord.PartitionState.OWNING, ctx);

            rec.hasExpiringEntries((variant & 1) != 0);

            return rec;
        }
        if (cls == SnapshotMetadata.class) {
            return new SnapshotMetadata(new UUID(n, n + 1L), "snapshot-" + n, "node-a", "folder-" + n, true, 4096,
                List.of(n, n + 1), n, List.of(n), Set.of("node-a", "node-b"),
                Set.of(new GroupPartitionId(n, 1), new GroupPartitionId(n, 2), new GroupPartitionId(n + 1, 3)),
                null, null, true, false, null);
        }

        if (IgniteDataTransferObject.class.isAssignableFrom(cls) && !Modifier.isAbstract(cls.getModifiers())) {
            Object obj = U.newInstance(cls);

            if (path.add(cls)) {
                // Remove the variant offset so each nested flag keeps the same bit pattern across passes.
                nested.put(obj, fields(obj, true, n - variant));
                path.remove(cls);
            }

            return obj;
        }

        if (cls.isArray()) {
            Object arr = Array.newInstance(cls.getComponentType(), size);

            for (int i = 0; i < size; i++)
                Array.set(arr, i, sampleValue(cls.getComponentType(), n + i));

            return arr;
        }

        return sample(cls, n);
    }

    /**
     * Encodes the field position one bit per variant so swapping two flags changes at least one sample.
     * The extra all-false variant also detects a reader that always sets a flag to true.
     */
    private static boolean flagValue(int position, int variant, int parent) {
        int max = (1 << (VARIANTS - 1)) - 1;

        assertTrue("Increase the number of boolean sample bits for position " + position, position <= max);

        int pattern = 1 + (parent + position - 1) % max;

        return ((pattern >>> variant) & 1) != 0;
    }

    /** Gives adjacent fields distinct non-default values to detect reordering. */
    private static Object sample(Class<?> type, int n) {
        if (type == int.class || type == Integer.class)
            return n;
        if (type == long.class || type == Long.class)
            return (long)n;
        if (type == short.class || type == Short.class)
            return (short)n;
        if (type == byte.class || type == Byte.class)
            return (byte)n;
        if (type == char.class || type == Character.class)
            return (char)('a' + n);
        if (type == boolean.class || type == Boolean.class)
            return (n & 1) != 0;
        if (type == float.class || type == Float.class)
            return n + 0.25f;
        if (type == double.class || type == Double.class)
            return n + 0.25d;
        if (type == String.class || type == Object.class)
            return "field-" + n;
        if (type == UUID.class)
            return new UUID(n, n + 1);
        if (type == IgniteUuid.class)
            return new IgniteUuid(new UUID(n, n + 1), n);
        if (type == AffinityTopologyVersion.class)
            return new AffinityTopologyVersion(n, n + 1);
        if (type == GridCacheVersion.class)
            return new GridCacheVersion(n, n + 1L, n, 1);
        if (type.isEnum() && type.getEnumConstants().length > 0)
            return type.getEnumConstants()[n % type.getEnumConstants().length];

        throw new IllegalArgumentException("Unsupported sample type: " + type);
    }
}
