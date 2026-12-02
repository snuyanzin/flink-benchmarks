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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileInputSplit;
import org.apache.flink.core.fs.Path;
import org.apache.flink.table.sources.format.RowCsvInputFormat;
import org.apache.flink.types.Row;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

/** Parses TPC-DS store_sales.dat with the columns TPC-DS query 8 reads, without running a job. */
public class TpcdsCsvParseBenchmark extends BenchmarkBase {

    @Param({""})
    public String dataDirectory;

    private RowCsvInputFormat inputFormat;
    private FileInputSplit[] splits;

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + TpcdsCsvParseBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void setUp() throws Exception {
        if (dataDirectory == null || dataDirectory.isEmpty()) {
            throw new IllegalArgumentException(
                    "Set dataDirectory to a directory containing store_sales.dat.");
        }
        // ss_sold_date_sk, ss_store_sk, ss_net_profit
        inputFormat =
                new RowCsvInputFormat(
                        new Path(Paths.get(dataDirectory, "store_sales.dat").toString()),
                        new TypeInformation<?>[] {Types.LONG, Types.LONG, Types.BIG_DEC},
                        "\n",
                        "|",
                        new int[] {0, 7, 22},
                        true);
        inputFormat.configure(new Configuration());
        splits = inputFormat.createInputSplits(1);
    }

    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public void parseStoreSales(Blackhole blackhole) throws Exception {
        Row reuse = new Row(3);
        for (FileInputSplit split : splits) {
            inputFormat.open(split);
            Row row;
            while ((row = inputFormat.nextRecord(reuse)) != null) {
                blackhole.consume(row);
            }
            inputFormat.close();
        }
    }
}
