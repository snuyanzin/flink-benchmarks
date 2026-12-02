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
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.time.LocalDate;

/**
 * Benchmarks SQL filters with an IN list (SEARCH among points) and BETWEEN (SEARCH among ranges) on
 * INT and DATE columns. Values cycle through ten distinct values, so half of the records pass.
 */
public class SqlInListBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;
    private static final LocalDate BASE_DATE = LocalDate.of(2024, 1, 1);

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlInListBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void inList(FlinkEnvironmentContext context) throws Exception {
        runOnInt(context, "SELECT x FROM t WHERE x IN (1, 2, 3, 4, 5)");
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void between(FlinkEnvironmentContext context) throws Exception {
        runOnInt(context, "SELECT x FROM t WHERE x BETWEEN 1 AND 5");
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void inListDate(FlinkEnvironmentContext context) throws Exception {
        runOnDate(
                context,
                "SELECT x FROM t WHERE x IN (DATE '2024-01-02', DATE '2024-01-03', "
                        + "DATE '2024-01-04', DATE '2024-01-05', DATE '2024-01-06')");
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void betweenDate(FlinkEnvironmentContext context) throws Exception {
        runOnDate(
                context, "SELECT x FROM t WHERE x BETWEEN DATE '2024-01-02' AND DATE '2024-01-06'");
    }

    private static void runOnInt(FlinkEnvironmentContext context, String sql) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        DataStream<Integer> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> (int) (i % 10))
                        .returns(Types.INT);
        run(context, source, sql);
    }

    private static void runOnDate(FlinkEnvironmentContext context, String sql) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        DataStream<LocalDate> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> BASE_DATE.plusDays(i % 10))
                        .returns(Types.LOCAL_DATE);
        run(context, source, sql);
    }

    private static void run(FlinkEnvironmentContext context, DataStream<?> source, String sql)
            throws Exception {
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("x"));
        Table result = tableEnvironment.sqlQuery(sql);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
