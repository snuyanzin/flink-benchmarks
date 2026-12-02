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

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.AggregatePhaseStrategy;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import static org.apache.flink.table.api.config.OptimizerConfigOptions.TABLE_OPTIMIZER_AGG_PHASE_STRATEGY;

/** Benchmarks SQL aggregation over decimals with varying precision and scale. */
public class SqlWideDecimalAggregateBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;
    private static final int GROUPS = 16;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + SqlWideDecimalAggregateBenchmark.class.getCanonicalName()
                                        + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void aggregateWideDecimal(SqlWideDecimalAggregateContext context) throws Exception {
        context.jobGraph.setJobID(JobID.generate());
        context.miniCluster.executeJobBlocking(context.jobGraph);
    }

    @State(Scope.Thread)
    public static class SqlWideDecimalAggregateContext extends FlinkEnvironmentContext {

        /** Precision and scale of the decimal input, encoded as precision_scale. */
        @Param({"2_1", "5_2", "10_2", "16_2", "38_2"})
        public String decimalType;

        private JobGraph jobGraph;

        @Setup
        public void buildJobGraph() {
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);

            String groupKey = "MOD(sequence, " + GROUPS + ")";
            int scaleFactor = (int) Math.pow(10, decimalScale());
            String amount =
                    "CAST(MOD(sequence, "
                            + scaleFactor
                            + ") AS DECIMAL("
                            + decimalPrecision()
                            + ", "
                            + decimalScale()
                            + "))";

            DataStreamSource<Long> input = env.fromSequence(0, RECORDS_PER_INVOCATION - 1);
            StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env);
            // pre-aggregate before the shuffle so the measurement is dominated by aggregation
            tableEnvironment
                    .getConfig()
                    .set(TABLE_OPTIMIZER_AGG_PHASE_STRATEGY, AggregatePhaseStrategy.TWO_PHASE);
            tableEnvironment.createTemporaryView(
                    "source_table", tableEnvironment.fromDataStream(input).as("sequence"));
            Table result =
                    tableEnvironment.sqlQuery(
                            "SELECT "
                                    + groupKey
                                    + " AS customer_id, SUM("
                                    + amount
                                    + ") FROM source_table GROUP BY "
                                    + groupKey);
            tableEnvironment.toDataStream(result).addSink(new DiscardingSink<>());

            StreamGraph streamGraph = env.getStreamGraph();
            jobGraph = StreamingJobGraphGenerator.createJobGraph(streamGraph);
        }

        private int decimalPrecision() {
            return Integer.parseInt(decimalType.substring(0, decimalType.indexOf('_')));
        }

        private int decimalScale() {
            return Integer.parseInt(decimalType.substring(decimalType.indexOf('_') + 1));
        }
    }
}
