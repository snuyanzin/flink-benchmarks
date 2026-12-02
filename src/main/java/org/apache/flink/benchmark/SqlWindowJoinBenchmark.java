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

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.types.Row;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/** Benchmarks a SQL window join of two TUMBLE windows on the window bounds and a key. */
public class SqlWindowJoinBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INPUT = 1_000_000;
    private static final long WINDOW_MILLIS = 15 * 60 * 1000L;

    // each key occurs once per window on each side, so every record joins exactly once
    @Param({"1000", "100000"})
    public int recordsPerWindow;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlWindowJoinBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INPUT)
    public void windowJoin(FlinkEnvironmentContext context) throws Exception {
        context.env.setParallelism(1);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        // the joined result has several rowtime columns, the discarding sink needs none of them
        tableEnvironment
                .getConfig()
                .set(
                        ExecutionConfigOptions.TABLE_EXEC_SINK_ROWTIME_INSERTER,
                        ExecutionConfigOptions.RowtimeInserter.DISABLED);
        tableEnvironment.createTemporaryView("MyTable", input(context, tableEnvironment, "a"));
        tableEnvironment.createTemporaryView("MyTable1", input(context, tableEnvironment, "b"));

        Table result =
                tableEnvironment.sqlQuery(
                        "SELECT * "
                                + "FROM ("
                                + "  SELECT * FROM TABLE(TUMBLE(TABLE MyTable, DESCRIPTOR(ts), INTERVAL '15' MINUTE))"
                                + ") L "
                                + "JOIN ("
                                + "  SELECT * FROM TABLE(TUMBLE(TABLE MyTable1, DESCRIPTOR(ts), INTERVAL '15' MINUTE))"
                                + ") R "
                                + "ON L.window_start = R.window_start AND L.window_end = R.window_end "
                                + "AND L.a = R.b");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }

    private Table input(
            FlinkEnvironmentContext context,
            StreamTableEnvironment tableEnvironment,
            String keyName) {
        final int perWindow = recordsPerWindow;
        DataStream<Row> rows =
                context.env
                        .fromSequence(0, RECORDS_PER_INPUT - 1)
                        .map(
                                i ->
                                        Row.of(
                                                (int) (i % perWindow),
                                                (i / perWindow) * WINDOW_MILLIS + i % perWindow))
                        .returns(
                                Types.ROW_NAMED(
                                        new String[] {keyName, "t"}, Types.INT, Types.LONG));
        return tableEnvironment.fromDataStream(
                rows,
                Schema.newBuilder()
                        .column(keyName, DataTypes.INT())
                        .column("t", DataTypes.BIGINT())
                        .columnByExpression("ts", "TO_TIMESTAMP_LTZ(t, 3)")
                        .watermark("ts", "ts - INTERVAL '1' SECOND")
                        .build());
    }
}
