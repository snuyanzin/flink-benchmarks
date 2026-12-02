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
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.util.Arrays;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Band join with the nested loop join: for each probe row, the operator iterates over all buffered
 * build rows and evaluates a non-equi condition. One operation is one (probe, build) pair.
 */
public class SqlNestedLoopJoinBenchmark extends BenchmarkBase {

    private static final int PAIRS = 100_000_000;

    // zero-padded, so strings order like the numbers; 7 characters are stored inline in the row
    private static final int STRING_LENGTH = 7;

    // 100: per-probe-row overhead matters, 10000: iterating the build buffer dominates; the
    // largest build side (10 predicates, 20 columns) stays below the default 10 mb of
    // table.exec.resource.external-buffer-memory, so nothing spills
    @Param({"100", "1000", "10000"})
    public int buildRows;

    // the build columns are read as primitives (BIGINT) or as objects (STRING)
    @Param({"BIGINT", "STRING"})
    public String keyType;

    // number of ANDed BETWEEN predicates, each on its own pair of build columns; the first one
    // already rejects almost every pair, so the rest only add the cost of reading their columns
    @Param({"1", "10"})
    public int predicates;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlNestedLoopJoinBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(PAIRS)
    public void nestedLoopJoin(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        context.env.setParallelism(1);

        final int probeRows = PAIRS / buildRows;
        // each range matches at most one probe value, so the output stays small and the per-pair
        // work dominates
        final long step = Math.max(1, probeRows / buildRows);
        final boolean isString = "STRING".equals(keyType);
        final int columns = 2 * predicates;
        final TypeInformation<?> type = isString ? Types.STRING : Types.LONG;

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(context.env);

        final String[] probeNames = {"v"};
        DataStream<Row> probe =
                context.env
                        .fromSequence(0, probeRows - 1)
                        .map(i -> Row.of(value(i, isString)))
                        .returns(Types.ROW_NAMED(probeNames, type));
        tableEnvironment.createTemporaryView("probe", tableEnvironment.fromDataStream(probe));

        final String[] buildNames =
                IntStream.rangeClosed(1, predicates)
                        .boxed()
                        .flatMap(k -> Arrays.stream(new String[] {"lo" + k, "hi" + k}))
                        .toArray(String[]::new);
        final TypeInformation<?>[] buildTypes = new TypeInformation<?>[columns];
        Arrays.fill(buildTypes, type);
        DataStream<Row> ranges =
                context.env
                        .fromSequence(0, buildRows - 1)
                        .map(
                                i -> {
                                    final Object point = value(i * step, isString);
                                    final Object[] fields = new Object[columns];
                                    Arrays.fill(fields, point);
                                    return Row.of(fields);
                                })
                        .returns(Types.ROW_NAMED(buildNames, buildTypes));
        tableEnvironment.createTemporaryView("ranges", tableEnvironment.fromDataStream(ranges));

        final String condition =
                IntStream.rangeClosed(1, predicates)
                        .mapToObj(k -> "l.v BETWEEN r.lo" + k + " AND r.hi" + k)
                        .collect(Collectors.joining(" AND "));
        // the hint makes ranges the build side, which is not decided by size estimates otherwise
        Table joined =
                tableEnvironment.sqlQuery(
                        "SELECT /*+ NEST_LOOP(r) */ l.v FROM probe AS l JOIN ranges AS r ON "
                                + condition);
        tableEnvironment.toDataStream(joined).addSink(new DiscardingSink<>());
        context.execute();
    }

    private static Object value(long i, boolean isString) {
        if (!isString) {
            return i;
        }
        final String decimal = Long.toString(i);
        return "0".repeat(STRING_LENGTH - decimal.length()) + decimal;
    }
}
