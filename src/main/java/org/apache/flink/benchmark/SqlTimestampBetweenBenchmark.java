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
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.time.LocalDateTime;

/** Filters rows with {@code ts BETWEEN t1 AND t2}, which keeps half of them. */
public class SqlTimestampBetweenBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    // the values are spread over 1000 seconds from BASE, and the bounds take the middle half
    private static final LocalDateTime BASE = LocalDateTime.of(2024, 1, 1, 0, 0, 0, 123_456_789);
    private static final String QUERY =
            "SELECT ts FROM t WHERE ts BETWEEN TIMESTAMP '2024-01-01 00:04:10'"
                    + " AND TIMESTAMP '2024-01-01 00:12:30'";

    // 3: stored as a long of millis, 9: stored with the nanos of the milli as well
    @Param({"3", "9"})
    public int precision;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*" + SqlTimestampBetweenBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void timestampBetween(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        DataStream<LocalDateTime> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> BASE.plusSeconds(i % 1000))
                        .returns(Types.LOCAL_DATE_TIME);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        Table table =
                tableEnvironment.fromDataStream(
                        source,
                        Schema.newBuilder().column("f0", DataTypes.TIMESTAMP(precision)).build());
        tableEnvironment.createTemporaryView("t", table.as("ts"));

        Table result = tableEnvironment.sqlQuery(QUERY);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
