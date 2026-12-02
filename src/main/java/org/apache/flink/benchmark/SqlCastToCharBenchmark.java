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
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/** Casts a column to {@code CHAR(n)}, with a value shorter than, as long as, or longer than n. */
public class SqlCastToCharBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    private static final String STRING_VALUE = "HeLLo WoRLD 1234567";
    private static final long BIGINT_VALUE = 1234567890123456789L;

    @Param({"string", "bigint"})
    public String inputType;

    // pad: the value is shorter than n, exact: as long as n, trim: longer than n
    @Param({"pad", "exact", "trim"})
    public String fit;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlCastToCharBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void castToChar(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        final DataStream<?> source;
        final int valueLength;
        if ("string".equals(inputType)) {
            source =
                    context.env
                            .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                            .map(i -> STRING_VALUE)
                            .returns(Types.STRING);
            valueLength = STRING_VALUE.length();
        } else {
            source =
                    context.env
                            .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                            .map(i -> BIGINT_VALUE)
                            .returns(Types.LONG);
            valueLength = String.valueOf(BIGINT_VALUE).length();
        }
        final int charLength;
        switch (fit) {
            case "pad":
                charLength = valueLength * 2;
                break;
            case "exact":
                charLength = valueLength;
                break;
            case "trim":
                charLength = valueLength / 2;
                break;
            default:
                throw new IllegalArgumentException(fit);
        }

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("v"));

        Table result =
                tableEnvironment.sqlQuery("SELECT CAST(v AS CHAR(" + charLength + ")) FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }
}
