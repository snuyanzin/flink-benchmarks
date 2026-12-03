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
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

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
 * Joins a large table with a small one on {@code a.x = b.x AND a.y > b.y}, with y of type INT or
 * STRING. Every row of a matches one row of b on x, and the condition on y passes half of them.
 */
public class SqlJoinNonEquiConditionBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    private static final int KEYS = 1000;

    // the rows repeat, so that generating them doesn't take time from the query
    private static final int DISTINCT_ROWS = 10 * KEYS;

    @Param({"INT", "STRING"})
    public String type;

    private Row[] left;

    private Row[] right;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlJoinNonEquiConditionBenchmark.class.getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void setUp() {
        // y in 0..9 on the left and 4 on the right, so that "a.y > b.y" passes half of the rows
        left = new Row[DISTINCT_ROWS];
        for (int r = 0; r < DISTINCT_ROWS; r++) {
            left[r] = Row.of(r % KEYS, value(r / KEYS));
        }
        right = new Row[KEYS];
        for (int k = 0; k < KEYS; k++) {
            right[k] = Row.of(k, value(4));
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void join(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final TypeInformation<Row> rowType =
                Types.ROW_NAMED(
                        new String[] {"x", "y"},
                        Types.INT,
                        "INT".equals(type) ? Types.INT : Types.STRING);

        final Row[] leftRows = left;
        DataStream<Row> a =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> leftRows[(int) (i % DISTINCT_ROWS)])
                        .returns(rowType);
        final Row[] rightRows = right;
        DataStream<Row> b =
                context.env
                        .fromSequence(0, KEYS - 1)
                        .map(i -> rightRows[i.intValue()])
                        .returns(rowType);

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("a", tableEnvironment.fromDataStream(a));
        tableEnvironment.createTemporaryView("b", tableEnvironment.fromDataStream(b));

        Table result =
                tableEnvironment.sqlQuery(
                        "SELECT a.x, a.y FROM a JOIN b ON a.x = b.x AND a.y > b.y");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }

    private Object value(int v) {
        return "INT".equals(type) ? (Object) v : String.valueOf(v);
    }
}
