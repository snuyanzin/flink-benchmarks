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

/** Benchmarks SQL PARSE_JSON read only at a literal path, with a varying JSON document length. */
public class SqlParseJsonPathBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 100_000;

    @Param({"100", "1000", "10000", "100000"})
    public int jsonLength;

    private String json;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlParseJsonPathBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildJson() {
        // {"a":"xx...x","k":"v"} with exactly jsonLength chars and no backslash
        final String tail = "\",\"k\":\"v\"}";
        StringBuilder sb = new StringBuilder("{\"a\":\"");
        while (sb.length() < jsonLength - tail.length()) {
            sb.append('x');
        }
        json = sb.append(tail).toString();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void parseJsonPath(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        String document = json;
        DataStream<String> input =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> document)
                        .returns(Types.STRING);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(input).as("j"));

        Table result =
                tableEnvironment.sqlQuery("SELECT CAST(PARSE_JSON(j)['k'] AS STRING) FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
