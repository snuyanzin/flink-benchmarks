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

import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.data.binary.BinaryStringDataUtil;
import org.apache.flink.table.runtime.functions.SqlFunctionUtils;
import org.apache.flink.table.runtime.functions.SqlLikeChainChecker;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.nio.charset.StandardCharsets;
import java.util.Random;

/**
 * The substring searches behind POSITION / LOCATE, INSTR, LIKE '%x%', LIKE with several parts
 * and SPLIT, on binary strings as they are read from rows. The text is random lowercase letters
 * and spaces; the needle is found at the end of the text or not at all. An operation is one call.
 */
public class StringSearchBenchmark extends BenchmarkBase {

    @Param({"32", "256", "2048"})
    public int length;

    // "rare": the needle starts with a byte that is not in the text otherwise; "common": with 'e',
    // which is in about 1 of 27 bytes
    @Param({"rare", "common"})
    public String firstByte;

    @Param({"end", "none"})
    public String match;

    private BinaryStringData text;
    private BinaryStringData needle;
    private SqlLikeChainChecker likeChain;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + StringSearchBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void setUp() {
        final String needleString = "rare".equals(firstByte) ? "zebra" : "eagle";
        // without 'z', and without the needle itself
        final String alphabet = "abcdefghijklmnopqrstuvwxy ";
        final Random random = new Random(42);
        final StringBuilder builder = new StringBuilder(length);
        while (builder.length() < length) {
            builder.append(alphabet.charAt(random.nextInt(alphabet.length())));
            if (builder.indexOf(needleString) >= 0) {
                builder.setLength(builder.length() - 1);
            }
        }
        if ("end".equals(match)) {
            builder.replace(length - needleString.length(), length, needleString);
        }

        // fromBytes keeps only the bytes, so the search runs on the binary form
        text = BinaryStringData.fromBytes(builder.toString().getBytes(StandardCharsets.UTF_8));
        needle = BinaryStringData.fromBytes(needleString.getBytes(StandardCharsets.UTF_8));
        // generated code uses contains() for this pattern; patterns with several parts, such as
        // '%a%b%', use the checker, which searches each part with SegmentsUtil.find
        likeChain = new SqlLikeChainChecker("%" + needleString + "%");
    }

    /** POSITION(needle IN text) and LOCATE(needle, text). */
    @Benchmark
    public int position() {
        return SqlFunctionUtils.position(needle, text);
    }

    /** INSTR(text, needle). */
    @Benchmark
    public int instr() {
        return SqlFunctionUtils.instr(text, needle, 1, 1);
    }

    /** LIKE '%needle%', which the generated code turns into contains(). */
    @Benchmark
    public boolean likeContains() {
        return text.contains(needle);
    }

    /** LIKE with several parts, through the chain checker. */
    @Benchmark
    public boolean likeChain() {
        return likeChain.check(text);
    }

    /** SPLIT(text, needle). */
    @Benchmark
    public BinaryStringData[] split() {
        return BinaryStringDataUtil.splitByWholeSeparatorPreserveAllTokens(text, needle);
    }
}
