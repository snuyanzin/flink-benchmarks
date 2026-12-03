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

import java.util.Random;

/** Casts a string column of digits to INT, BIGINT or DECIMAL. */
public class SqlCastStringToNumberBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    // the values repeat, so that generating them doesn't take time from the query
    private static final int DISTINCT_VALUES = 4096;

    // <target>_<digits>; DECIMAL values have 2 fractional digits, at most 18 bytes with the point,
    // so that they stay in the compact form
    @Param({"INT_4", "INT_9", "BIGINT_4", "BIGINT_18", "DECIMAL_8", "DECIMAL_17"})
    public String cast;

    private String[] values;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlCastStringToNumberBenchmark.class.getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildValues() {
        final int digits = Integer.parseInt(cast.substring(cast.indexOf('_') + 1));
        final boolean decimal = cast.startsWith("DECIMAL");
        final Random random = new Random(42);
        values = new String[DISTINCT_VALUES];
        for (int i = 0; i < DISTINCT_VALUES; i++) {
            final StringBuilder sb = new StringBuilder(digits + 1);
            sb.append((char) ('1' + random.nextInt(9)));
            for (int d = 1; d < digits; d++) {
                if (decimal && d == digits - 2) {
                    sb.append('.');
                }
                sb.append((char) ('0' + random.nextInt(10)));
            }
            values[i] = sb.toString();
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void castStringToNumber(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final String[] strings = values;
        DataStream<String> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> strings[(int) (i % DISTINCT_VALUES)])
                        .returns(Types.STRING);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("s"));

        final String target = cast.startsWith("DECIMAL") ? "DECIMAL(18, 2)" : cast.split("_")[0];
        Table result = tableEnvironment.sqlQuery("SELECT CAST(s AS " + target + ") FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
