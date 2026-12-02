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

import org.apache.flink.table.api.JsonValueOnEmptyOrError;
import org.apache.flink.table.runtime.functions.SqlJsonUtils;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

/**
 * Benchmarks the runtime calls of JSON_VALUE without a Flink job: parsing the document and then
 * evaluating the path, as the generated code does, and parsing alone to separate the two.
 */
public class JsonValueFunctionBenchmark extends BenchmarkBase {

    @Param({"10", "1000"})
    public int fieldCount;

    @Param({"10", "1000"})
    public int valueLength;

    @Param({"false", "true"})
    public boolean escaped;

    private String json;
    private String path;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + JsonValueFunctionBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void buildJson() {
        // with escaping, every value contains a quote and a new line once
        StringBuilder value = new StringBuilder(escaped ? "a\\\"b\\n" : "");
        while (value.length() < valueLength) {
            value.append('x');
        }
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < fieldCount; i++) {
            sb.append(i > 0 ? "," : "")
                    .append("\"field")
                    .append(i)
                    .append("\":\"")
                    .append(value)
                    .append('"');
        }
        json = sb.append('}').toString();
        // the last field, so a format that scans would have to read the whole document
        path = "$.field" + (fieldCount - 1);
    }

    @Benchmark
    public Object jsonValue() {
        return SqlJsonUtils.jsonValue(
                SqlJsonUtils.jsonParse(json),
                path,
                JsonValueOnEmptyOrError.NULL,
                null,
                JsonValueOnEmptyOrError.NULL,
                null);
    }

    @Benchmark
    public Object jsonParse() {
        return SqlJsonUtils.jsonParse(json);
    }
}
