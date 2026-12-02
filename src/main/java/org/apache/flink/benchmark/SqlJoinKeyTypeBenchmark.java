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

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/** Compares SQL inner joins on integer and 50-character string keys. */
public class SqlJoinKeyTypeBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INPUT = 1_000_000;
    private static final int STRING_KEY_LENGTH = 50;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlJoinKeyTypeBenchmark.class.getCanonicalName() + ".*")
                        .build();

        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INPUT)
    public void joinOnInt(FlinkEnvironmentContext context) throws Exception {
        context.env.setParallelism(1);
        DataStreamSource<Tuple2<Integer, Integer>> left =
                context.env.addSource(new IntKeySource(RECORDS_PER_INPUT));
        DataStreamSource<Tuple2<Integer, Integer>> right =
                context.env.addSource(new IntKeySource(RECORDS_PER_INPUT));
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        executeJoin(
                context,
                tableEnvironment,
                tableEnvironment.fromDataStream(left).as("join_key", "payload"),
                tableEnvironment.fromDataStream(right).as("join_key", "payload"));
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INPUT)
    public void joinOnString50(FlinkEnvironmentContext context) throws Exception {
        context.env.setParallelism(1);
        DataStreamSource<Tuple2<String, Integer>> left =
                context.env.addSource(new StringKeySource(RECORDS_PER_INPUT));
        DataStreamSource<Tuple2<String, Integer>> right =
                context.env.addSource(new StringKeySource(RECORDS_PER_INPUT));
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        executeJoin(
                context,
                tableEnvironment,
                tableEnvironment.fromDataStream(left).as("join_key", "payload"),
                tableEnvironment.fromDataStream(right).as("join_key", "payload"));
    }

    private static void executeJoin(
            FlinkEnvironmentContext context,
            StreamTableEnvironment tableEnvironment,
            Table leftTable,
            Table rightTable)
            throws Exception {
        tableEnvironment.createTemporaryView("left_table", leftTable);
        tableEnvironment.createTemporaryView("right_table", rightTable);

        Table joined =
                tableEnvironment.sqlQuery(
                        "SELECT l.join_key FROM left_table AS l "
                                + "JOIN right_table AS r ON l.join_key = r.join_key");
        tableEnvironment.toDataStream(joined).addSink(new DiscardingSink<>());
        context.execute();
    }

    private static final class IntKeySource implements SourceFunction<Tuple2<Integer, Integer>> {
        private static final long serialVersionUID = 1L;
        private final int count;
        private volatile boolean running = true;

        private IntKeySource(int count) {
            this.count = count;
        }

        @Override
        public void run(SourceContext<Tuple2<Integer, Integer>> context) {
            for (int i = 0; i < count && running; i++) {
                context.collect(Tuple2.of(i, 1));
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    private static final class StringKeySource implements SourceFunction<Tuple2<String, Integer>> {
        private static final long serialVersionUID = 1L;
        private final int count;
        private volatile boolean running = true;

        private StringKeySource(int count) {
            this.count = count;
        }

        @Override
        public void run(SourceContext<Tuple2<String, Integer>> context) {
            for (int i = 0; i < count && running; i++) {
                context.collect(Tuple2.of(toFiftyCharacterKey(i), 1));
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    private static String toFiftyCharacterKey(int value) {
        String decimal = Integer.toString(value);
        return "0".repeat(STRING_KEY_LENGTH - decimal.length()) + decimal;
    }
}
