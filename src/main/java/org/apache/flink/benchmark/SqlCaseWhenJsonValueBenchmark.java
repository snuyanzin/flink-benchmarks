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

/**
 * Benchmarks CASE WHEN with JSON_VALUE in every condition and every branch, over rows that hold
 * different JSON documents. Each document matches a different branch.
 */
public class SqlCaseWhenJsonValueBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 100_000;

    @Param({"2", "5", "10", "20"})
    public int branchCount;

    private String[] documents;
    private String query;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlCaseWhenJsonValueBenchmark.class.getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildQuery() {
        // one document per branch: {"type":"t<i>","value":"v<i>","id":<i>,"tags":[...]}
        documents = new String[branchCount];
        for (int i = 0; i < branchCount; i++) {
            documents[i] =
                    "{\"type\":\"t"
                            + i
                            + "\",\"value\":\"v"
                            + i
                            + "\",\"id\":"
                            + i
                            + ",\"tags\":[\"a\",\"b\",\"c\"]}";
        }
        StringBuilder sb = new StringBuilder("SELECT CASE");
        for (int i = 0; i < branchCount; i++) {
            sb.append(" WHEN JSON_VALUE(j, '$.type') = 't")
                    .append(i)
                    .append("' THEN JSON_VALUE(j, '$.value')");
        }
        query = sb.append(" ELSE 'none' END FROM t").toString();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void caseWhenJsonValue(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        String[] docs = documents;
        DataStream<String> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> docs[(int) (i % docs.length)])
                        .returns(Types.STRING);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("j"));

        Table result = tableEnvironment.sqlQuery(query);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
