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
import org.apache.flink.api.java.tuple.Tuple1;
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

/** Benchmarks SQL aggregation with AVG and SUM over the same input expression. */
public class SqlAggregateCommonSubexpressionBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlAggregateCommonSubexpressionBenchmark.class
                                                .getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void avgAndSum(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        DataStreamSource<Tuple1<Integer>> input =
                context.env.addSource(new IntegerSource(RECORDS_PER_INVOCATION));
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(input).as("x"));

        Table result = tableEnvironment.sqlQuery("SELECT AVG(x), SUM(x) FROM t");
        tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());
        context.execute();
    }

    private static final class IntegerSource implements SourceFunction<Tuple1<Integer>> {
        private static final long serialVersionUID = 1L;
        private final int count;
        private volatile boolean running = true;

        private IntegerSource(int count) {
            this.count = count;
        }

        @Override
        public void run(SourceContext<Tuple1<Integer>> context) {
            for (int i = 0; i < count && running; i++) {
                context.collect(Tuple1.of(i));
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }
}
