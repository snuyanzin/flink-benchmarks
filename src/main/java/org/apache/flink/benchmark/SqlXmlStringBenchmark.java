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

/** Writes a variant with one text or attribute field with {@code XML_STRING}. */
public class SqlXmlStringBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    @Param({"10", "100", "1000", "10000"})
    public int inputLength;

    // escaped: has chars that XML escapes
    @Param({"ascii", "nonAscii", "escaped"})
    public String content;

    // text: {"doc":"..."}, attribute: {"doc":{"@a":"..."}}
    @Param({"text", "attribute"})
    public String field;

    private String input;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlXmlStringBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildInput() {
        final String words;
        switch (content) {
            case "ascii":
                words = "HeLLo WoRLD ";
                break;
            case "nonAscii":
                words = "HÉLLo WÖRLD ";
                break;
            case "escaped":
                words = "Tom & <Jerry> ";
                break;
            default:
                throw new IllegalArgumentException(content);
        }
        StringBuilder sb = new StringBuilder();
        while (sb.length() < inputLength) {
            sb.append(words);
        }
        // the words have no chars that JSON escapes
        final String value = "\"" + sb.substring(0, inputLength) + "\"";
        switch (field) {
            case "text":
                input = "{\"doc\":" + value + "}";
                break;
            case "attribute":
                input = "{\"doc\":{\"@a\":" + value + "}}";
                break;
            default:
                throw new IllegalArgumentException(field);
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void xmlString(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        String value = input;
        DataStream<String> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> value)
                        .returns(Types.STRING);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("s"));

        Table result = tableEnvironment.sqlQuery("SELECT XML_STRING(PARSE_JSON(s)) FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
