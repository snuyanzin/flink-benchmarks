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
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.codesplit.JavaCodeSplitter;
import org.apache.flink.table.runtime.generated.GeneratedClass;
import org.apache.flink.table.runtime.operators.CodeGenOperatorFactory;

import org.codehaus.janino.SimpleCompiler;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Map;

/**
 * Benchmarks SQL BETWEEN on a DATE column for ranges of different length and prints the size of the
 * code generated for the query. The input covers twice the range, so half of the records pass.
 */
public class SqlDateBetweenBenchmark extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 1_000_000;
    private static final LocalDate LOWER = LocalDate.of(2000, 1, 1);

    @Param({"1", "10", "100"})
    public int rangeYears;

    private String sql;
    private LocalDate inputStart;
    private long inputDays;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + SqlDateBetweenBenchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Setup
    public void setUp() throws Exception {
        LocalDate upper = LOWER.plusYears(rangeYears).minusDays(1);
        sql = "SELECT x FROM t WHERE x BETWEEN DATE '" + LOWER + "' AND DATE '" + upper + "'";
        inputStart = LOWER.minusYears(rangeYears);
        inputDays = ChronoUnit.DAYS.between(inputStart, upper) + 1;

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        printGeneratedCodeSize(query(env));
    }

    @Benchmark
    @OperationsPerInvocation(RECORDS_PER_INVOCATION)
    public void dateBetween(FlinkEnvironmentContext context) throws Exception {
        context.env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        query(context.env).addSink(new DiscardingSink<>());
        context.execute();
    }

    private DataStream<?> query(StreamExecutionEnvironment env) {
        LocalDate start = inputStart;
        long days = inputDays;
        DataStream<LocalDate> source =
                env.fromSequence(0, RECORDS_PER_INVOCATION - 1)
                        .map(i -> start.plusDays(i % days))
                        .returns(Types.LOCAL_DATE);
        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env);
        tableEnvironment.createTemporaryView("t", tableEnvironment.fromDataStream(source).as("x"));
        Table result = tableEnvironment.sqlQuery(sql);
        return tableEnvironment.toDataStream(result);
    }

    /**
     * Prints, for each class generated for the one-input operators of the query: the source length
     * before and after code splitting (as compiled at runtime), the bytecode size of the compiled
     * class and its inner classes, and the bytecode length of its largest method.
     */
    private void printGeneratedCodeSize(DataStream<?> stream) throws Exception {
        for (Transformation<?> transformation :
                stream.getTransformation().getTransitivePredecessors()) {
            if (!(transformation instanceof OneInputTransformation)) {
                continue;
            }
            StreamOperatorFactory<?> factory =
                    ((OneInputTransformation<?, ?>) transformation).getOperatorFactory();
            if (!(factory instanceof CodeGenOperatorFactory)) {
                continue;
            }
            GeneratedClass<?> generated = ((CodeGenOperatorFactory<?>) factory).getGeneratedClass();
            String code = generated.getCode();
            String splitCode =
                    JavaCodeSplitter.split(
                            code,
                            TableConfigOptions.MAX_LENGTH_GENERATED_CODE.defaultValue(),
                            TableConfigOptions.MAX_MEMBERS_GENERATED_CODE.defaultValue());

            // e.g. generated-code/rangeYears-100/BatchExecCalc$7.java and .split.java
            Path dir =
                    Paths.get(System.getProperty("generatedCodeDir", "generated-code"))
                            .resolve("rangeYears-" + rangeYears);
            Files.createDirectories(dir);
            Files.write(
                    dir.resolve(generated.getClassName() + ".java"),
                    code.getBytes(StandardCharsets.UTF_8));
            Files.write(
                    dir.resolve(generated.getClassName() + ".split.java"),
                    splitCode.getBytes(StandardCharsets.UTF_8));

            SimpleCompiler compiler = new SimpleCompiler();
            compiler.setParentClassLoader(Thread.currentThread().getContextClassLoader());
            compiler.cook(splitCode);

            long bytecodeBytes = 0;
            int largestMethod = 0;
            for (Map.Entry<String, byte[]> classFile : compiler.getBytecodes().entrySet()) {
                bytecodeBytes += classFile.getValue().length;
                largestMethod =
                        Math.max(largestMethod, largestMethodCodeLength(classFile.getValue()));
            }
            System.out.printf(
                    "%nrangeYears=%d %s: source %d chars, split source %d chars, "
                            + "bytecode %d bytes in %d classes, largest method %d bytes%n",
                    rangeYears,
                    generated.getClassName(),
                    code.length(),
                    splitCode.length(),
                    bytecodeBytes,
                    compiler.getBytecodes().size(),
                    largestMethod);
        }
    }

    /** Reads the class file and returns the largest code_length of its methods. */
    private static int largestMethodCodeLength(byte[] classFile) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(classFile));
        in.skipBytes(8); // magic, minor, major
        int constantPoolCount = in.readUnsignedShort();
        String[] utf8 = new String[constantPoolCount];
        for (int i = 1; i < constantPoolCount; i++) {
            int tag = in.readUnsignedByte();
            switch (tag) {
                case 1: // Utf8
                    utf8[i] = in.readUTF();
                    break;
                case 7: // Class
                case 8: // String
                case 16: // MethodType
                case 19: // Module
                case 20: // Package
                    in.skipBytes(2);
                    break;
                case 15: // MethodHandle
                    in.skipBytes(3);
                    break;
                case 3: // Integer
                case 4: // Float
                case 9: // Fieldref
                case 10: // Methodref
                case 11: // InterfaceMethodref
                case 12: // NameAndType
                case 17: // Dynamic
                case 18: // InvokeDynamic
                    in.skipBytes(4);
                    break;
                case 5: // Long
                case 6: // Double
                    in.skipBytes(8);
                    i++;
                    break;
                default:
                    throw new IOException("Unknown constant pool tag " + tag);
            }
        }
        in.skipBytes(6); // access_flags, this_class, super_class
        in.skipBytes(2 * in.readUnsignedShort()); // interfaces
        int fieldCount = in.readUnsignedShort();
        for (int i = 0; i < fieldCount; i++) {
            in.skipBytes(6);
            skipAttributes(in);
        }
        int largest = 0;
        int methodCount = in.readUnsignedShort();
        for (int i = 0; i < methodCount; i++) {
            in.skipBytes(6); // access_flags, name_index, descriptor_index
            int attributeCount = in.readUnsignedShort();
            for (int a = 0; a < attributeCount; a++) {
                String name = utf8[in.readUnsignedShort()];
                int length = in.readInt();
                if ("Code".equals(name)) {
                    in.skipBytes(4); // max_stack, max_locals
                    int codeLength = in.readInt();
                    largest = Math.max(largest, codeLength);
                    in.skipBytes(length - 8);
                } else {
                    in.skipBytes(length);
                }
            }
        }
        return largest;
    }

    private static void skipAttributes(DataInputStream in) throws IOException {
        int attributeCount = in.readUnsignedShort();
        for (int a = 0; a < attributeCount; a++) {
            in.skipBytes(2);
            in.skipBytes(in.readInt());
        }
    }
}
