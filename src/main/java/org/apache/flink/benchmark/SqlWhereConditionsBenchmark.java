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

import java.util.Arrays;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Filters with a WHERE of N conditions combined with AND or OR, one condition per STRING column. Every
 * condition is evaluated for every row: all but the last always pass (AND) or always fail (OR), and
 * the last one passes half of the rows.
 */
public class SqlWhereConditionsBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    private static final int COLUMNS = 15;

    // the rows repeat, so that generating them doesn't take time from the query
    private static final int DISTINCT_ROWS = 1000;

    @Param({"AND", "OR"})
    public String combine;

    @Param({"5", "10", "15"})
    public int conditions;

    private String sql;

    private Row[] rows;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlWhereConditionsBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void setUp() {
        // values '0'..'9', so that "c < '5'" passes half of the rows
        rows = new Row[DISTINCT_ROWS];
        for (int r = 0; r < DISTINCT_ROWS; r++) {
            final Object[] values = new Object[COLUMNS];
            for (int c = 0; c < COLUMNS; c++) {
                values[c] = String.valueOf((r + c) % 10);
            }
            rows[r] = Row.of(values);
        }

        final String always = "AND".equals(combine) ? " >= '0'" : " < '0'";
        sql =
                "SELECT c1 FROM t WHERE "
                        + IntStream.rangeClosed(1, conditions)
                                .mapToObj(c -> "c" + c + (c == conditions ? " < '5'" : always))
                                .collect(Collectors.joining(" " + combine + " "));
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void where(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final TypeInformation<?>[] types = new TypeInformation<?>[COLUMNS];
        Arrays.fill(types, Types.STRING);
        final String[] names =
                IntStream.rangeClosed(1, COLUMNS).mapToObj(c -> "c" + c).toArray(String[]::new);

        final Row[] values = rows;
        DataStream<Row> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> values[(int) (i % DISTINCT_ROWS)])
                        .returns(Types.ROW_NAMED(names, types));
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source));

        Table result = tableEnvironment.sqlQuery(sql);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
