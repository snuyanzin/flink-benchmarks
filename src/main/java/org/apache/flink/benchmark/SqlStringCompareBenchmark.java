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

/** Filters a string column by comparing it with a literal. */
public class SqlStringCompareBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    @Param({"10", "100", "1000"})
    public int inputLength;

    @Param({"ascii", "nonAscii"})
    public String content;

    // equals: s = literal, greaterThan: s > literal
    @Param({"equals", "greaterThan"})
    public String predicate;

    // string: the value reaches the filter as a Java string, as from a source chained to it;
    // binary: as UTF-8 bytes, since without chaining the rows are serialized between operators
    @Param({"string", "binary"})
    public String representation;

    private String input;

    private String literal;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlStringCompareBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildInput() {
        final String words = "ascii".equals(content) ? "HeLLo WoRLD " : "HÉLLo WÖRLD ";
        StringBuilder sb = new StringBuilder();
        while (sb.length() < inputLength) {
            sb.append(words);
        }
        input = sb.substring(0, inputLength);
        // differs only in the last char, so the whole value is compared and no row matches
        literal = input.substring(0, inputLength - 1) + '~';
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void stringCompare(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        if ("binary".equals(representation)) {
            context.env.disableOperatorChaining();
        }

        String value = input;
        DataStream<String> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> value)
                        .returns(Types.STRING);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("s"));

        final String operator = "equals".equals(predicate) ? "=" : ">";
        Table result =
                tableEnvironment.sqlQuery(
                        "SELECT s FROM t WHERE s " + operator + " '" + literal + "'");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
