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

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.util.CloseableIterator;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

/**
 * JMH benchmark for TPC-H query 1. Set {@code dataDirectory} to the directory containing the
 * lineitem.tbl file, with '|' separated fields and no trailing '|'.
 */
public class TpchQuery1Benchmark extends BenchmarkBase {

    // column types as in the TPC-H specification
    private static final String LINEITEM_DDL =
            "CREATE TABLE lineitem ("
                    + " l_orderkey BIGINT,"
                    + " l_partkey BIGINT,"
                    + " l_suppkey BIGINT,"
                    + " l_linenumber INT,"
                    + " l_quantity DECIMAL(15, 2),"
                    + " l_extendedprice DECIMAL(15, 2),"
                    + " l_discount DECIMAL(15, 2),"
                    + " l_tax DECIMAL(15, 2),"
                    + " l_returnflag STRING,"
                    + " l_linestatus STRING,"
                    + " l_shipdate DATE,"
                    + " l_commitdate DATE,"
                    + " l_receiptdate DATE,"
                    + " l_shipinstruct STRING,"
                    + " l_shipmode STRING,"
                    + " l_comment STRING"
                    + ") WITH ("
                    + " 'connector' = 'filesystem',"
                    + " 'path' = '%s',"
                    + " 'format' = 'csv',"
                    + " 'csv.field-delimiter' = '|')";

    private static final String QUERY =
            "SELECT l_returnflag, l_linestatus,"
                    + " SUM(l_quantity) AS sum_qty,"
                    + " SUM(l_extendedprice) AS sum_base_price,"
                    + " SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,"
                    + " SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,"
                    + " AVG(l_quantity) AS avg_qty,"
                    + " AVG(l_extendedprice) AS avg_price,"
                    + " AVG(l_discount) AS avg_disc,"
                    + " COUNT(*) AS count_order"
                    + " FROM lineitem"
                    + " WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY"
                    + " GROUP BY l_returnflag, l_linestatus"
                    + " ORDER BY l_returnflag, l_linestatus";

    @Param({""})
    public String dataDirectory;

    private TableEnvironment tableEnvironment;

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + TpchQuery1Benchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @org.openjdk.jmh.annotations.Setup
    public void setUp() {
        if (dataDirectory == null || dataDirectory.isEmpty()) {
            throw new IllegalArgumentException(
                    "Set dataDirectory to a directory containing the TPC-H lineitem.tbl file.");
        }
        Path inputFile = Paths.get(dataDirectory, "lineitem.tbl");
        if (!Files.isRegularFile(inputFile)) {
            throw new IllegalArgumentException(
                    "Missing TPC-H input file: " + inputFile.toAbsolutePath());
        }
        tableEnvironment = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tableEnvironment.executeSql(
                String.format(LINEITEM_DDL, inputFile.toAbsolutePath().toUri()));
    }

    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public void query1() throws Exception {
        TableResult result = tableEnvironment.sqlQuery(QUERY).execute();
        try (CloseableIterator<?> rows = result.collect()) {
            while (rows.hasNext()) {
                rows.next();
            }
        }
    }
}
