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

/**
 * Groups rows by a string field of a VARIANT, as {@code GROUP BY CAST(v['a']['b'] AS STRING)}, so
 * that the cast's result goes into the group key without being turned into a Java string.
 */
public class SqlVariantGroupByBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    // the titles that the rows rotate through, as the groups
    private static final String[] TITLES = {
        "Moby Dick",
        "Bartleby, the Scrivener",
        "Billy Budd",
        "Typee",
        "Omoo",
        "Redburn",
        "White-Jacket",
        "Pierre"
    };

    private static final String[] JSONS = new String[TITLES.length];

    static {
        for (int i = 0; i < TITLES.length; i++) {
            JSONS[i] =
                    "{\"store\":\"Main Street\",\"book\":{\"author\":\"Herman Melville\","
                            + "\"title\":\""
                            + TITLES[i]
                            + "\",\"year\":1851,\"price\":8.99,\"tags\":[\"novel\",\"sea\"]},"
                            + "\"open\":true}";
        }
    }

    private static final String KEY = "CAST(v['book']['title'] AS STRING)";

    // variant: the column is a VARIANT, so only the access, the cast and the grouping run per
    // row; json: the column is the JSON text, which PARSE_JSON parses first
    @Param({"variant", "json"})
    public String input;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlVariantGroupByBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void groupBy(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        final String from;
        if ("variant".equals(input)) {
            DataStream<Variant> source =
                    context.env
                            .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                            .map(new ParsedVariants())
                            .returns(Types.VARIANT);
            tableEnvironment.createTemporaryView(
                    "t", tableEnvironment.fromDataStream(source).as("v"));
            from = "t";
        } else {
            DataStream<String> source =
                    context.env
                            .fromSequence(0, RECORDS_PER_INVOCATION - 1)
                            .map(i -> JSONS[(int) (i % JSONS.length)])
                            .returns(Types.STRING);
            tableEnvironment.createTemporaryView(
                    "t", tableEnvironment.fromDataStream(source).as("j"));
            from = "(SELECT PARSE_JSON(j) AS v FROM t)";
        }
        Table result =
                tableEnvironment.sqlQuery(
                        "SELECT "
                                + KEY
                                + " AS title, COUNT(*) AS cnt FROM "
                                + from
                                + " GROUP BY "
                                + KEY);
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }

    /** Returns the VARIANTs of the titles in turn, parsed once per task. */
    private static final class ParsedVariants implements MapFunction<Long, Variant> {
        private static final long serialVersionUID = 1L;
        private transient Variant[] variants;

        @Override
        public Variant map(Long value) throws Exception {
            if (variants == null) {
                variants = new Variant[JSONS.length];
                for (int i = 0; i < JSONS.length; i++) {
                    variants[i] = BinaryVariantInternalBuilder.parseJson(JSONS[i], false);
                }
            }
            return variants[(int) (value % JSONS.length)];
        }
    }
}
