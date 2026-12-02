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

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/** Parses a string column into a TIME. */
public class SqlParseTimeBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    // the values repeat, so that generating them doesn't take time from the query
    private static final int DISTINCT_VALUES = 4096;

    private static final long MILLIS_PER_DAY = 86_400_000L;

    private static final DateTimeFormatter SECONDS_FORMAT = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final DateTimeFormatter MILLIS_FORMAT =
            DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    // seconds: CAST(s AS TIME) of 'HH:mm:ss'; millis: CAST(s AS TIME(3)) of 'HH:mm:ss.SSS'
    @Param({"seconds", "millis"})
    public String precision;

    private String[] values;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlParseTimeBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildValues() {
        final boolean millis = "millis".equals(precision);
        values = new String[DISTINCT_VALUES];
        for (int i = 0; i < DISTINCT_VALUES; i++) {
            final LocalTime time =
                    LocalTime.ofNanoOfDay((i * 7_919_113L) % MILLIS_PER_DAY * 1_000_000L);
            values[i] = time.format(millis ? MILLIS_FORMAT : SECONDS_FORMAT);
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void parseTime(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final String[] strings = values;
        DataStream<String> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> strings[(int) (i % DISTINCT_VALUES)])
                        .returns(Types.STRING);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("s"));

        final String expression;
        switch (precision) {
            case "seconds":
                expression = "CAST(s AS TIME)";
                break;
            case "millis":
                expression = "CAST(s AS TIME(3))";
                break;
            default:
                throw new IllegalArgumentException(precision);
        }
        Table result = tableEnvironment.sqlQuery("SELECT " + expression + " FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
