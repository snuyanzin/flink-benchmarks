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
import org.apache.flink.table.api.config.TableConfigOptions;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/**
 * Updates the buffer of one built-in aggregate function per row, whose update code is generated
 * from the expressions of its {@code DeclarativeAggregateFunction}.
 */
public class SqlDeclarativeAggregateBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    private static final int GROUPS = 4;

    // longer than any of the generated methods, so that none of them is split
    private static final int NO_SPLIT_MAX_LENGTH = 1_000_000;

    @Param({"SUM", "MIN", "MAX", "AVG", "COUNT"})
    public String aggregate;

    // split: the default threshold, which splits the method that updates the buffer per row;
    // noSplit: a threshold above the length of every method, so the update code alone is measured
    @Param({"split", "noSplit"})
    public String codeSplit;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlDeclarativeAggregateBenchmark.class.getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void aggregate(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        DataStream<Tuple2<Long, Double>> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> Tuple2.of(i % GROUPS, (double) i))
                        .returns(Types.TUPLE(Types.LONG, Types.DOUBLE));
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        if ("noSplit".equals(codeSplit)) {
            tableEnvironment
                    .getConfig()
                    .set(TableConfigOptions.MAX_LENGTH_GENERATED_CODE, NO_SPLIT_MAX_LENGTH);
        }
        tableEnvironment.createTemporaryView(
                "t", tableEnvironment.fromDataStream(source).as("k", "x"));

        Table result =
                tableEnvironment.sqlQuery("SELECT k, " + aggregate + "(x) FROM t GROUP BY k");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
