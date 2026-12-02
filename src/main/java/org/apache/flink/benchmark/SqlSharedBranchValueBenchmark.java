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

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/**
 * Benchmarks a value shared by two CASE expressions, each needing it only in a branch. Of three
 * rows, one takes the first CASE's branch, one the second's and one neither, so the per-record cost
 * of sharing is also paid for rows that never use the value.
 *
 * <p>{@code cheap}: the shared value is {@code id * 2 + 1}, so sharing it may cost more than
 * computing it twice; {@code json}: it is {@code JSON_VALUE(TRIM(j), '$.value')}.
 */
public class SqlSharedBranchValueBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 100_000;

    @Param({"cheap", "json"})
    public String kind;

    private String query;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlSharedBranchValueBenchmark.class.getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildQuery() {
        final boolean cheap = kind.equals("cheap");
        final String value = cheap ? "id * 2 + 1" : "JSON_VALUE(TRIM(j), '$.value')";
        final String secondUse = cheap ? "v + 3" : "CONCAT(v, '!')";
        query =
                "SELECT CASE WHEN MOD(id, 3) = 0 THEN v END, "
                        + "CASE WHEN MOD(id, 3) = 1 THEN "
                        + secondUse
                        + " END FROM (SELECT "
                        + value
                        + " AS v, id FROM t)";
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void sharedBranchValue(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        DataStream<Tuple2<Long, String>> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> Tuple2.of(i, " {\"type\":\"t\",\"value\":\"v\",\"id\":1} "))
                        .returns(Types.TUPLE(Types.LONG, Types.STRING));
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView(
                "t", tableEnvironment.fromDataStream(source).as("id", "j"));

        Table result = tableEnvironment.sqlQuery(query);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
