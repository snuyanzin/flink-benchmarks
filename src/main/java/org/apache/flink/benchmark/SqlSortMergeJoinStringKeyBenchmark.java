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

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/**
 * Joins two inputs on a string key with the sort-merge join, which sorts both inputs by a
 * normalized key built from the first bytes of the string.
 */
public class SqlSortMergeJoinStringKeyBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INPUT = 1_000_000;

    // leaves the sort-merge join as the only join operator
    private static final String DISABLED_JOINS = "ShuffleHashJoin,BroadcastHashJoin,NestedLoopJoin";

    // 8: shorter than the normalized key of 16 bytes, 16: as long, 50: longer, so the
    // comparator compares the rest of keys whose first 16 bytes are equal
    @Param({"8", "16", "50"})
    public int keyLength;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlSortMergeJoinStringKeyBenchmark.class
                                                .getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INPUT)
    public void sortMergeJoin(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        context.env.setParallelism(1);

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment
                .getConfig()
                .set(ExecutionConfigOptions.TABLE_EXEC_DISABLED_OPERATORS, DISABLED_JOINS);
        tableEnvironment.createTemporaryView(
                "left_table", tableEnvironment.fromDataStream(keys(context)).as("k", "v"));
        tableEnvironment.createTemporaryView(
                "right_table", tableEnvironment.fromDataStream(keys(context)).as("k", "v"));

        Table joined =
                tableEnvironment.sqlQuery(
                        "SELECT l.k FROM left_table AS l JOIN right_table AS r ON l.k = r.k");
        tableEnvironment.toDataStream(joined).addSink(new DiscardingSink<>());
        context.execute();
    }

    // distinct keys, zero-padded to keyLength, in reverse order so that the sort has work to do
    private DataStream<Tuple2<String, Integer>> keys(FlinkEnvironmentContext context) {
        final int length = keyLength;
        return context.env
                .fromSequence(0, RECORDS_PER_INPUT - 1)
                .map(
                        i -> {
                            final String decimal = Long.toString(RECORDS_PER_INPUT - 1 - i);
                            return Tuple2.of("0".repeat(length - decimal.length()) + decimal, 1);
                        })
                .returns(Types.TUPLE(Types.STRING, Types.INT));
    }
}
