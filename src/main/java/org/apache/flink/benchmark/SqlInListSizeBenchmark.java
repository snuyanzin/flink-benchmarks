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
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Filters an INT or STRING column with {@code x IN (...)} of the given size. Values cycle through
 * twice as many distinct values as the list has, so half of the records pass.
 */
public class SqlInListSizeBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    @Param({"INT", "STRING"})
    public String type;

    @Param({"20", "200"})
    public int size;

    private String sql;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlInListSizeBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildQuery() {
        sql =
                "SELECT x FROM t WHERE x IN ("
                        + IntStream.range(0, size)
                                .mapToObj(this::literal)
                                .collect(Collectors.joining(", "))
                        + ")";
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void inList(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final int distinct = 2 * size;
        final DataStream<?> source;
        if ("INT".equals(type)) {
            source =
                    context.env
                            .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                            .map(i -> intValue((int) (i % distinct)))
                            .returns(Types.INT);
        } else {
            final String[] values =
                    IntStream.range(0, distinct)
                            .mapToObj(SqlInListSizeBenchmark::stringValue)
                            .toArray(String[]::new);
            source =
                    context.env
                            .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                            .map(i -> values[(int) (i % distinct)])
                            .returns(Types.STRING);
        }

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("x"));
        Table result = tableEnvironment.sqlQuery(sql);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }

    private String literal(int k) {
        return "INT".equals(type) ? String.valueOf(intValue(k)) : "'" + stringValue(k) + "'";
    }

    // far apart, so that the list stays a list of points and isn't merged into ranges
    private static int intValue(int k) {
        return k * 7;
    }

    // of equal length, so that the literals aren't padded to a common CHAR length
    private static String stringValue(int k) {
        return String.format("value_%04d", k);
    }
}
