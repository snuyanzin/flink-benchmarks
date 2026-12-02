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

import org.apache.flink.table.codesplit.JavaCodeSplitter;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.util.concurrent.TimeUnit;

/**
 * Benchmarks {@link JavaCodeSplitter} on a generated class with {@link #size} fields and one method
 * with {@link #size} local variables and if/else statements, so that every rewriter has work.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(1)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
public class JavaCodeSplitterBenchmark extends BenchmarkBase {

    @Param({"1000", "4000", "16000"})
    public int size;

    private String body;
    private long counter;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + JavaCodeSplitterBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void generateCode() {
        StringBuilder sb = new StringBuilder(" {\n");
        for (int i = 0; i < size; i++) {
            sb.append("  int f").append(i).append(";\n");
        }
        sb.append("  public void process(int x) {\n");
        for (int i = 0; i < size; i++) {
            sb.append("    int a").append(i).append(" = x + f").append(i).append(";\n");
            sb.append("    if (a")
                    .append(i)
                    .append(" > 0) { f")
                    .append(i)
                    .append(" = a")
                    .append(i)
                    .append("; } else { f")
                    .append(i)
                    .append(" = -a")
                    .append(i)
                    .append("; }\n");
        }
        body = sb.append("  }\n}\n").toString();
    }

    @Benchmark
    public String split() {
        // a new class name each time, JavaCodeSplitter caches results by code
        return JavaCodeSplitter.split("public class Gen" + counter++ + body, 4000, 10000);
    }
}
