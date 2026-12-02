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
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.time.LocalDate;

/** Runs TPC-H Q1 over generated {@code lineitem} rows with the columns that Q1 reads. */
public class SqlTpchQ1Benchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    // the rows repeat, so that generating them doesn't take time from the query
    private static final int DISTINCT_ROWS = 4096;

    private static final LocalDate FIRST_SHIP_DATE = LocalDate.of(1992, 1, 2);
    private static final int SHIP_DATE_DAYS = 2526;
    private static final LocalDate CURRENT_DATE = LocalDate.of(1995, 6, 17);

    private static final TypeInformation<Row> LINEITEM_TYPE =
            Types.ROW_NAMED(
                    new String[] {
                        "l_quantity",
                        "l_extendedprice",
                        "l_discount",
                        "l_tax",
                        "l_returnflag",
                        "l_linestatus",
                        "l_shipdate"
                    },
                    Types.DOUBLE,
                    Types.DOUBLE,
                    Types.DOUBLE,
                    Types.DOUBLE,
                    Types.STRING,
                    Types.STRING,
                    Types.LOCAL_DATE);

    private static final String Q1 =
            "SELECT\n"
                    + "    l_returnflag,\n"
                    + "    l_linestatus,\n"
                    + "    SUM(l_quantity) AS sum_qty,\n"
                    + "    SUM(l_extendedprice) AS sum_base_price,\n"
                    + "    SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,\n"
                    + "    SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,\n"
                    + "    AVG(l_quantity) AS avg_qty,\n"
                    + "    AVG(l_extendedprice) AS avg_price,\n"
                    + "    AVG(l_discount) AS avg_disc,\n"
                    + "    COUNT(*) AS count_order\n"
                    + "FROM lineitem\n"
                    + "WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY\n"
                    + "GROUP BY l_returnflag, l_linestatus\n"
                    + "ORDER BY l_returnflag, l_linestatus";

    private Row[] rows;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlTpchQ1Benchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    // Values in the ranges of the TPC-H generator. Rows shipped after CURRENT_DATE are open,
    // the others are returned or accepted.
    @Setup
    public void buildRows() {
        rows = new Row[DISTINCT_ROWS];
        for (int i = 0; i < DISTINCT_ROWS; i++) {
            final double quantity = 1 + i % 50;
            final double price = 900 + (i * 7) % 1100 + (i % 100) / 100.0;
            final LocalDate shipDate = FIRST_SHIP_DATE.plusDays((i * 7919L) % SHIP_DATE_DAYS);
            final boolean open = shipDate.isAfter(CURRENT_DATE);
            rows[i] =
                    Row.of(
                            quantity,
                            quantity * price,
                            (i % 11) / 100.0,
                            (i % 9) / 100.0,
                            open ? "N" : (i % 2 == 0 ? "R" : "A"),
                            open ? "O" : "F",
                            shipDate);
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void q1(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final Row[] lineitems = rows;
        DataStream<Row> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> lineitems[(int) (i % DISTINCT_ROWS)])
                        .returns(LINEITEM_TYPE);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("lineitem", tableEnvironment.fromDataStream(source));

        Table result = tableEnvironment.sqlQuery(Q1);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
