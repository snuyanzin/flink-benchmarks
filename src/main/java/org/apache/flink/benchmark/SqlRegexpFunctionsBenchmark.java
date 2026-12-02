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

/*
Benchmark                               (function)  (patternCount)   Mode  Cnt     Score      Error   Units
SqlRegexpFunctionsBenchmark.regexp          REGEXP               1  thrpt    4  5384.866 ±  285.419  ops/ms
SqlRegexpFunctionsBenchmark.regexp          REGEXP             100  thrpt    4    29.050 ±    3.808  ops/ms
SqlRegexpFunctionsBenchmark.regexp  REGEXP_EXTRACT               1  thrpt    4  3283.467 ± 2783.290  ops/ms
SqlRegexpFunctionsBenchmark.regexp  REGEXP_EXTRACT             100  thrpt    4    24.384 ±    2.186  ops/ms
SqlRegexpFunctionsBenchmark.regexp  REGEXP_REPLACE               1  thrpt    4  3725.370 ±  459.907  ops/ms
SqlRegexpFunctionsBenchmark.regexp  REGEXP_REPLACE             100  thrpt    4    22.121 ±    3.594  ops/ms

 */
/** Benchmarks REGEXP, REGEXP_EXTRACT and REGEXP_REPLACE with constant patterns. */
public class SqlRegexpFunctionsBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;
    private static final String INPUT = "abcdef-123";

    @Param({"REGEXP", "REGEXP_EXTRACT", "REGEXP_REPLACE"})
    public String function;

    // more distinct patterns than the 64 entries of the per-thread pattern cache evict each other
    @Param({"1", "10", "50", "100"})
    public int patternCount;

    private String query;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlRegexpFunctionsBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildQuery() {
        StringBuilder sb = new StringBuilder("SELECT ");
        sb.append(function.equals("REGEXP") ? "" : "CONCAT(");
        for (int i = 0; i < patternCount; i++) {
            if (i > 0) {
                sb.append(function.equals("REGEXP") ? " AND " : ", ");
            }
            // distinct literal patterns that all match the input
            String pattern = "'([a-z]+)-(\\d+)(" + i + ")?'";
            switch (function) {
                case "REGEXP":
                    sb.append("REGEXP(s, ").append(pattern).append(')');
                    break;
                case "REGEXP_EXTRACT":
                    sb.append("REGEXP_EXTRACT(s, ").append(pattern).append(", 2)");
                    break;
                default:
                    sb.append("REGEXP_REPLACE(s, ").append(pattern).append(", 'x')");
            }
        }
        query = sb.append(function.equals("REGEXP") ? "" : ")").append(" FROM t").toString();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void regexp(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        DataStream<String> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> INPUT)
                        .returns(Types.STRING);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("s"));

        Table result = tableEnvironment.sqlQuery(query);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
