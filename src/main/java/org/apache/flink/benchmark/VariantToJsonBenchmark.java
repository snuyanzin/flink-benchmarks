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

import org.apache.flink.types.variant.BinaryVariant;
import org.apache.flink.types.variant.BinaryVariantInternalBuilder;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/**
 * Benchmarks formatting a VARIANT object as JSON, which escapes every key and string value. Without
 * {@link #escaped} no string needs escaping, the common case.
 */
public class VariantToJsonBenchmark extends BenchmarkBase {

    @Param({"10", "1000"})
    public int fieldCount;

    @Param({"10", "1000"})
    public int valueLength;

    @Param({"false", "true"})
    public boolean escaped;

    private BinaryVariant variant;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + VariantToJsonBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildVariant() throws Exception {
        // with escaping, every value contains a quote and a new line once
        StringBuilder value = new StringBuilder(escaped ? "a\\\"b\\n" : "");
        while (value.length() < valueLength) {
            value.append('x');
        }
        StringBuilder json = new StringBuilder("{");
        for (int i = 0; i < fieldCount; i++) {
            if (i > 0) {
                json.append(',');
            }
            json.append("\"field").append(i).append("\":\"").append(value).append('"');
        }
        variant = BinaryVariantInternalBuilder.parseJson(json.append('}').toString(), false);
    }

    @Benchmark
    public String toJson() {
        return variant.toJson();
    }
}
