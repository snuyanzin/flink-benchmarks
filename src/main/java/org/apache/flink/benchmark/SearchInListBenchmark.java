/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.benchmark;

import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.util.collections.DoubleHashSet;
import org.apache.flink.table.runtime.util.collections.IntHashSet;
import org.apache.flink.table.runtime.util.collections.LongHashSet;
import org.apache.flink.table.runtime.util.collections.ObjectHashSet;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.util.Random;

/**
 * The membership test of {@code x IN (c1, ..., cN)}: the hash set that the generated code of
 * SEARCH uses, against a chain of {@code x == c1 | ... | x == cN}. The constants are far apart, so
 * the set doesn't turn into a dense array. Half of the probe values are in the list. An operation
 * is one probe value.
 */
public class SearchInListBenchmark extends BenchmarkBase {

    private static final int PROBES = 4096;

    @Param({"INT", "BIGINT", "DOUBLE", "STRING"})
    public String type;

    @Param({"4", "8", "16"})
    public int constants;

    private int[] intConstants;
    private int[] intProbes;
    private IntHashSet intSet;

    private long[] longConstants;
    private long[] longProbes;
    private LongHashSet longSet;

    private double[] doubleConstants;
    private double[] doubleProbes;
    private DoubleHashSet doubleSet;

    private BinaryStringData[] stringConstants;
    private BinaryStringData[] stringProbes;
    private ObjectHashSet<BinaryStringData> stringSet;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SearchInListBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void setUp() {
        final Random random = new Random(42);
        // probe i is constant (i % constants) when it should match, otherwise a value between two
        // constants, which is never one of them
        final boolean[] hit = new boolean[PROBES];
        for (int i = 0; i < PROBES; i++) {
            hit[i] = random.nextBoolean();
        }

        intConstants = new int[constants];
        intProbes = new int[PROBES];
        intSet = new IntHashSet(constants);
        longConstants = new long[constants];
        longProbes = new long[PROBES];
        longSet = new LongHashSet(constants);
        doubleConstants = new double[constants];
        doubleProbes = new double[PROBES];
        doubleSet = new DoubleHashSet(constants);
        stringConstants = new BinaryStringData[constants];
        stringProbes = new BinaryStringData[PROBES];
        stringSet = new ObjectHashSet<>(constants);

        for (int k = 0; k < constants; k++) {
            intConstants[k] = k * 1_000_003 + 17;
            longConstants[k] = k * 1_000_000_007L + 17;
            doubleConstants[k] = k * 1_000_003.5 + 0.25;
            stringConstants[k] = BinaryStringData.fromString("value-" + (k * 7919 + 17));
            intSet.add(intConstants[k]);
            longSet.add(longConstants[k]);
            doubleSet.add(doubleConstants[k]);
            stringSet.add(stringConstants[k]);
        }
        intSet.optimize();
        longSet.optimize();
        doubleSet.optimize();
        stringSet.optimize();

        for (int i = 0; i < PROBES; i++) {
            final int k = i % constants;
            intProbes[i] = hit[i] ? intConstants[k] : intConstants[k] + 1;
            longProbes[i] = hit[i] ? longConstants[k] : longConstants[k] + 1;
            doubleProbes[i] = hit[i] ? doubleConstants[k] : doubleConstants[k] + 0.5;
            // a fresh copy, so that equals compares bytes as for values read from rows
            stringProbes[i] =
                    BinaryStringData.fromString(
                            hit[i] ? stringConstants[k].toString() : "value-x" + k);
        }
    }

    @Benchmark
    @OperationsPerInvocation(PROBES)
    public int hashSet() {
        int found = 0;
        switch (type) {
            case "INT":
                for (int v : intProbes) {
                    found += intSet.contains(v) ? 1 : 0;
                }
                break;
            case "BIGINT":
                for (long v : longProbes) {
                    found += longSet.contains(v) ? 1 : 0;
                }
                break;
            case "DOUBLE":
                for (double v : doubleProbes) {
                    found += doubleSet.contains(v) ? 1 : 0;
                }
                break;
            default:
                for (BinaryStringData v : stringProbes) {
                    found += stringSet.contains(v) ? 1 : 0;
                }
        }
        return found;
    }

    @Benchmark
    @OperationsPerInvocation(PROBES)
    public int chain() {
        int found = 0;
        switch (type) {
            case "INT":
                for (int v : intProbes) {
                    boolean match = false;
                    for (int c : intConstants) {
                        match |= v == c;
                    }
                    found += match ? 1 : 0;
                }
                break;
            case "BIGINT":
                for (long v : longProbes) {
                    boolean match = false;
                    for (long c : longConstants) {
                        match |= v == c;
                    }
                    found += match ? 1 : 0;
                }
                break;
            case "DOUBLE":
                for (double v : doubleProbes) {
                    boolean match = false;
                    for (double c : doubleConstants) {
                        match |= v == c;
                    }
                    found += match ? 1 : 0;
                }
                break;
            default:
                for (BinaryStringData v : stringProbes) {
                    boolean match = false;
                    for (BinaryStringData c : stringConstants) {
                        match |= v.equals(c);
                    }
                    found += match ? 1 : 0;
                }
        }
        return found;
    }
}
