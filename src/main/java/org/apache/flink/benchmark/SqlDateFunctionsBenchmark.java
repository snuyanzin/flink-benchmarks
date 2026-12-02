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

import java.time.LocalDate;
import java.util.HashMap;
import java.util.Map;

/** Runs the SQL functions that split dates into year, month and day, or build dates from them. */
public class SqlDateFunctionsBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    // the values repeat, so that generating them doesn't take time from the query
    private static final int DISTINCT_VALUES = 4096;

    // the ship dates of TPC-H: 1992-01-02 to 1998-12-01
    private static final LocalDate FIRST_DATE = LocalDate.of(1992, 1, 2);
    private static final int DAYS = 2526;

    private static final TypeInformation<Row> ROW_TYPE =
            Types.ROW_NAMED(
                    new String[] {"d", "ts", "s"},
                    Types.LOCAL_DATE,
                    Types.LOCAL_DATE_TIME,
                    Types.STRING);

    // d: DATE, ts: TIMESTAMP(9), s: the date as a 'yyyy-MM-dd' string
    private static final Map<String, String> EXPRESSIONS = new HashMap<>();

    static {
        EXPRESSIONS.put("timestampDiffMonth", "TIMESTAMPDIFF(MONTH, DATE '1990-01-01', d)");
        EXPRESSIONS.put("timestampDiffYear", "TIMESTAMPDIFF(YEAR, DATE '1990-01-01', d)");
        EXPRESSIONS.put("timestampAddMonth", "TIMESTAMPADD(MONTH, 3, d)");
        EXPRESSIONS.put("timestampPlusYear", "ts + INTERVAL '1' YEAR");
        EXPRESSIONS.put("extractWeek", "EXTRACT(WEEK FROM d)");
        EXPRESSIONS.put("extractDoy", "EXTRACT(DOY FROM d)");
        EXPRESSIONS.put("floorToMonth", "FLOOR(d TO MONTH)");
        EXPRESSIONS.put("ceilToYear", "CEIL(d TO YEAR)");
        EXPRESSIONS.put("extractQuarterOfTimestamp", "EXTRACT(QUARTER FROM ts)");
        EXPRESSIONS.put("castStringToDate", "CAST(s AS DATE)");
    }

    @Param({
        "timestampDiffMonth",
        "timestampDiffYear",
        "timestampAddMonth",
        "timestampPlusYear",
        "extractWeek",
        "extractDoy",
        "floorToMonth",
        "ceilToYear",
        "extractQuarterOfTimestamp",
        "castStringToDate"
    })
    public String function;

    private Row[] rows;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlDateFunctionsBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildRows() {
        rows = new Row[DISTINCT_VALUES];
        for (int i = 0; i < DISTINCT_VALUES; i++) {
            final LocalDate date = FIRST_DATE.plusDays((i * 7919L) % DAYS);
            rows[i] =
                    Row.of(
                            date,
                            date.atStartOfDay().plusSeconds((i * 104_729L) % 86_400),
                            date.toString());
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void dateFunction(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final Row[] inputs = rows;
        DataStream<Row> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> inputs[(int) (i % DISTINCT_VALUES)])
                        .returns(ROW_TYPE);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source));

        Table result = tableEnvironment.sqlQuery("SELECT " + EXPRESSIONS.get(function) + " FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
