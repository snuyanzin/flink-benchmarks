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

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

/** Benchmarks SQL {@code HOUR(v)} on a TIMESTAMP_LTZ or TIMESTAMP column. */
public class SqlHourBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    // the values repeat, so that generating them doesn't take time from the query
    private static final int DISTINCT_VALUES = 4096;

    // 2023-11-14T22:13:20Z
    private static final long BASE_EPOCH_MILLIS = 1_700_000_000_000L;
    // 3.6 seconds, so the rows cover about 4 hours
    private static final long STEP_MILLIS = 3_600L;

    @Param({"timestamp_ltz", "timestamp"})
    public String inputType;

    private Object[] values;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlHourBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildValues() {
        values = new Object[DISTINCT_VALUES];
        for (int i = 0; i < DISTINCT_VALUES; i++) {
            final Instant instant = Instant.ofEpochMilli(BASE_EPOCH_MILLIS + i * STEP_MILLIS);
            values[i] =
                    "timestamp_ltz".equals(inputType)
                            ? instant
                            : LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void hour(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final Object[] inputs = values;
        final DataStream<?> source;
        if ("timestamp_ltz".equals(inputType)) {
            source =
                    context.env
                            .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                            .map(i -> (Instant) inputs[(int) (i % DISTINCT_VALUES)])
                            .returns(Types.INSTANT);
        } else {
            source =
                    context.env
                            .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                            .map(i -> (LocalDateTime) inputs[(int) (i % DISTINCT_VALUES)])
                            .returns(Types.LOCAL_DATE_TIME);
        }
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("v"));

        Table result = tableEnvironment.sqlQuery("SELECT HOUR(v) FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
