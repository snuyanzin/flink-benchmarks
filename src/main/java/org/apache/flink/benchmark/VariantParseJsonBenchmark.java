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

import java.nio.charset.StandardCharsets;

/**
 * Benchmarks parsing UTF-8 JSON into a VARIANT, as PARSE_JSON does: an object of string fields and,
 * with {@link #arrays}, an array of numbers per field instead.
 */
public class VariantParseJsonBenchmark extends BenchmarkBase {

    @Param({"10", "1000"})
    public int fieldCount;

    // length of each string value, or number of elements of each array
    @Param({"10", "1000"})
    public int valueLength;

    @Param({"false", "true"})
    public boolean escaped;

    @Param({"false", "true"})
    public boolean arrays;

    private byte[] json;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + VariantParseJsonBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildJson() {
        String value;
        if (arrays) {
            StringBuilder array = new StringBuilder("[");
            for (int i = 0; i < valueLength; i++) {
                array.append(i > 0 ? "," : "").append(i * 1000);
            }
            value = array.append(']').toString();
        } else {
            // with escaping, every string contains a quote and a new line once
            StringBuilder str = new StringBuilder(escaped ? "\"a\\\"b\\n" : "\"");
            while (str.length() < valueLength + 1) {
                str.append('x');
            }
            value = str.append('"').toString();
        }
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < fieldCount; i++) {
            sb.append(i > 0 ? "," : "").append("\"field").append(i).append("\":").append(value);
        }
        json = sb.append('}').toString().getBytes(StandardCharsets.UTF_8);
    }

    @Benchmark
    public BinaryVariant parseJson() throws Exception {
        return BinaryVariantInternalBuilder.parseJson(json, false);
    }
}
