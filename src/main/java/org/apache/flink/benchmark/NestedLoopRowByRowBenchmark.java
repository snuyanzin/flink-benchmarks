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

import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.util.Random;

/**
 * Like {@link NestedLoopBuildColumnsBenchmark} without the Vector API, so it runs on any JDK:
 * compares one probe value with every build row for {@code build.v < probe}, row by row over
 * {@link BinaryRowData} as the nested-loop join does today, and with a branchless scalar mask over
 * a column. An operation is one pair.
 */
public class NestedLoopRowByRowBenchmark extends BenchmarkBase {

    private static final int BUILD_ROWS = 4096;

    // build rows per byteFlags block, as in the generated nested-loop join
    private static final int BLOCK = 1024;

    // the share of build rows that match each probe value
    @Param({"0.001", "0.01", "0.1", "0.5"})
    public double matchRate;

    private MemorySegment segment;
    private int rowSize;
    // reused for every row, as the join's buffer iterator does
    private BinaryRowData row;
    private long[] column;
    private final byte[] match = new byte[BLOCK];
    private long probe;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + NestedLoopRowByRowBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void setUp() {
        // the values 0 .. BUILD_ROWS - 1 in random order, so matches are spread over the blocks
        final long[] values = new long[BUILD_ROWS];
        for (int i = 0; i < BUILD_ROWS; i++) {
            values[i] = i;
        }
        final Random random = new Random(42);
        for (int i = BUILD_ROWS - 1; i > 0; i--) {
            final int j = random.nextInt(i + 1);
            final long tmp = values[i];
            values[i] = values[j];
            values[j] = tmp;
        }

        // the rows one after another in one segment, as the join's buffer stores them
        rowSize = BinaryRowData.calculateFixPartSizeInBytes(1);
        segment = MemorySegmentFactory.wrap(new byte[BUILD_ROWS * rowSize]);
        row = new BinaryRowData(1);
        column = new long[BUILD_ROWS];
        for (int i = 0; i < BUILD_ROWS; i++) {
            final BinaryRowData written = new BinaryRowData(1);
            final BinaryRowWriter writer = new BinaryRowWriter(written);
            writer.writeLong(0, values[i]);
            writer.complete();
            written.getSegments()[0].copyTo(written.getOffset(), segment, i * rowSize, rowSize);
            column[i] = values[i];
        }
        probe = (long) (BUILD_ROWS * matchRate);
    }

    private BinaryRowData rowAt(int index) {
        row.pointTo(segment, index * rowSize, rowSize);
        return row;
    }

    @Benchmark
    @OperationsPerInvocation(BUILD_ROWS)
    public void rowByRow(Blackhole blackhole) {
        for (int i = 0; i < BUILD_ROWS; i++) {
            row.pointTo(segment, i * rowSize, rowSize);
            if (!row.isNullAt(0) && row.getLong(0) < probe) {
                blackhole.consume(row);
            }
        }
    }

    @Benchmark
    @OperationsPerInvocation(BUILD_ROWS)
    public void byteFlags(Blackhole blackhole) {
        for (int base = 0; base < BUILD_ROWS; base += BLOCK) {
            // no dependency between iterations, so the JIT can vectorize this loop
            for (int j = 0; j < BLOCK; j++) {
                match[j] = (byte) (column[base + j] < probe ? 1 : 0);
            }
            for (int j = 0; j < BLOCK; j++) {
                if (match[j] != 0) {
                    blackhole.consume(rowAt(base + j));
                }
            }
        }
    }

    @Benchmark
    @OperationsPerInvocation(BUILD_ROWS)
    public void scalarMask(Blackhole blackhole) {
        for (int base = 0; base < BUILD_ROWS; base += Long.SIZE) {
            long matches = 0;
            for (int j = 0; j < Long.SIZE; j++) {
                matches |= (column[base + j] < probe ? 1L : 0L) << j;
            }
            while (matches != 0) {
                blackhole.consume(rowAt(base + Long.numberOfTrailingZeros(matches)));
                matches &= matches - 1;
            }
        }
    }
}
