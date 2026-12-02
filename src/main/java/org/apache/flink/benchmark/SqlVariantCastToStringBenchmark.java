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
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.variant.BinaryVariantInternalBuilder;
import org.apache.flink.types.variant.Variant;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/** Casts a string VARIANT to STRING, with a varying string length. */
public class SqlVariantCastToStringBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    @Param({"10", "100", "1000"})
    public int valueLength;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlVariantCastToStringBenchmark.class.getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void castToString(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        DataStream<Variant> source =
                context.env
                        .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(new StringVariant(valueLength))
                        .returns(Types.VARIANT);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("v"));

        Table result = tableEnvironment.sqlQuery("SELECT CAST(v AS STRING) FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }

    /** Returns the same string VARIANT for every record, parsed once per task. */
    private static final class StringVariant implements MapFunction<Long, Variant> {
        private static final long serialVersionUID = 1L;
        private final int length;
        private transient Variant variant;

        StringVariant(int length) {
            this.length = length;
        }

        @Override
        public Variant map(Long value) throws Exception {
            if (variant == null) {
                final StringBuilder sb = new StringBuilder("\"");
                for (int i = 0; i < length; i++) {
                    sb.append('x');
                }
                variant = BinaryVariantInternalBuilder.parseJson(sb.append('"').toString(), false);
            }
            return variant;
        }
    }
}
