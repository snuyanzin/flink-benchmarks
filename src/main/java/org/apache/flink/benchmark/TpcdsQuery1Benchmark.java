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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.catalog.ConnectorCatalogTable;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.sources.CsvTableSource;
import org.apache.flink.util.CloseableIterator;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

/**
 * JMH benchmark for TPC-DS query 1. Set {@code dataDirectory} to the directory containing official
 * TPC-DS .dat files.
 */
public class TpcdsQuery1Benchmark extends BenchmarkBase {

    private static final String QUERY =
            "WITH customer_total_return AS ("
                    + " SELECT sr_customer_sk AS ctr_customer_sk, sr_store_sk AS ctr_store_sk,"
                    + " SUM(sr_return_amt) AS ctr_total_return"
                    + " FROM store_returns, date_dim"
                    + " WHERE sr_returned_date_sk = d_date_sk AND d_year = 2000"
                    + " GROUP BY sr_customer_sk, sr_store_sk)"
                    + " SELECT c_customer_id FROM customer_total_return ctr1, store, customer"
                    + " WHERE ctr1.ctr_total_return > (SELECT AVG(ctr_total_return) * 1.2"
                    + " FROM customer_total_return ctr2"
                    + " WHERE ctr1.ctr_store_sk = ctr2.ctr_store_sk)"
                    + " AND s_store_sk = ctr1.ctr_store_sk AND s_state = 'TN'"
                    + " AND ctr1.ctr_customer_sk = c_customer_sk"
                    + " ORDER BY c_customer_id LIMIT 100";

    @Param({""})
    public String dataDirectory;

    private TableEnvironment tableEnvironment;

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + TpcdsQuery1Benchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @org.openjdk.jmh.annotations.Setup
    public void setUp() throws Exception {
        if (dataDirectory == null || dataDirectory.isEmpty()) {
            throw new IllegalArgumentException(
                    "Set dataDirectory to a directory containing the four TPC-DS input files: "
                            + "store_returns.dat, date_dim.dat, store.dat, and customer.dat.");
        }
        for (String table : new String[] {"store_returns", "date_dim", "store", "customer"}) {
            Path inputFile = Paths.get(dataDirectory, table + ".dat");
            if (!Files.isRegularFile(inputFile)) {
                throw new IllegalArgumentException(
                        "Missing TPC-DS input file: " + inputFile.toAbsolutePath());
            }
        }
        tableEnvironment = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        registerTable(dataDirectory, "store_returns", storeReturnsFields(), storeReturnsTypes());
        registerTable(dataDirectory, "date_dim", dateDimFields(), dateDimTypes());
        registerTable(dataDirectory, "store", storeFields(), storeTypes());
        registerTable(dataDirectory, "customer", customerFields(), customerTypes());
    }

    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public void query1() throws Exception {
        TableResult result = tableEnvironment.sqlQuery(QUERY).execute();
        try (CloseableIterator<?> rows = result.collect()) {
            while (rows.hasNext()) {
                rows.next();
            }
        }
    }

    private void registerTable(
            String dataDirectory, String table, String[] names, TypeInformation<?>[] types)
            throws Exception {
        CsvTableSource.Builder builder = CsvTableSource.builder();
        builder.path(Paths.get(dataDirectory, table + ".dat").toString())
                .fieldDelimiter("|")
                .emptyColumnAsNull()
                .lineDelimiter("\n");
        for (int i = 0; i < names.length; i++) {
            builder.field(names[i], types[i]);
        }
        ConnectorCatalogTable source = ConnectorCatalogTable.source(builder.build(), true);
        tableEnvironment
                .getCatalog(tableEnvironment.getCurrentCatalog())
                .orElseThrow(() -> new IllegalStateException("No current catalog"))
                .createTable(
                        new ObjectPath(tableEnvironment.getCurrentDatabase(), table),
                        source,
                        false);
    }

    private static String[] storeReturnsFields() {
        return new String[] {
            "sr_returned_date_sk",
            "sr_return_time_sk",
            "sr_item_sk",
            "sr_customer_sk",
            "sr_cdemo_sk",
            "sr_hdemo_sk",
            "sr_addr_sk",
            "sr_store_sk",
            "sr_reason_sk",
            "sr_ticket_number",
            "sr_return_quantity",
            "sr_return_amt",
            "sr_return_tax",
            "sr_return_amt_inc_tax",
            "sr_fee",
            "sr_return_ship_cost",
            "sr_refunded_cash",
            "sr_reversed_charge",
            "sr_store_credit",
            "sr_net_loss"
        };
    }

    private static TypeInformation<?>[] storeReturnsTypes() {
        return new TypeInformation<?>[] {
            Types.LONG,
            Types.LONG,
            Types.LONG,
            Types.LONG,
            Types.LONG,
            Types.LONG,
            Types.LONG,
            Types.LONG,
            Types.LONG,
            Types.LONG,
            Types.INT,
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC
        };
    }

    static String[] dateDimFields() {
        return new String[] {
            "d_date_sk",
            "d_date_id",
            "d_date",
            "d_month_seq",
            "d_week_seq",
            "d_quarter_seq",
            "d_year",
            "d_dow",
            "d_moy",
            "d_dom",
            "d_qoy",
            "d_fy_year",
            "d_fy_quarter_seq",
            "d_fy_week_seq",
            "d_day_name",
            "d_quarter_name",
            "d_holiday",
            "d_weekend",
            "d_following_holiday",
            "d_first_dom",
            "d_last_dom",
            "d_same_day_ly",
            "d_same_day_lq",
            "d_current_day",
            "d_current_week",
            "d_current_month",
            "d_current_quarter",
            "d_current_year"
        };
    }

    static TypeInformation<?>[] dateDimTypes() {
        return new TypeInformation<?>[] {
            Types.LONG,
            Types.STRING,
            Types.SQL_DATE,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.INT,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING
        };
    }

    static String[] storeFields() {
        return new String[] {
            "s_store_sk",
            "s_store_id",
            "s_rec_start_date",
            "s_rec_end_date",
            "s_closed_date_sk",
            "s_store_name",
            "s_number_employees",
            "s_floor_space",
            "s_hours",
            "s_manager",
            "s_market_id",
            "s_geography_class",
            "s_market_desc",
            "s_market_manager",
            "s_division_id",
            "s_division_name",
            "s_company_id",
            "s_company_name",
            "s_street_number",
            "s_street_name",
            "s_street_type",
            "s_suite_number",
            "s_city",
            "s_county",
            "s_state",
            "s_zip",
            "s_country",
            "s_gmt_offset",
            "s_tax_percentage"
        };
    }

    static TypeInformation<?>[] storeTypes() {
        return new TypeInformation<?>[] {
            Types.LONG,
            Types.STRING,
            Types.SQL_DATE,
            Types.SQL_DATE,
            Types.LONG,
            Types.STRING,
            Types.INT,
            Types.INT,
            Types.STRING,
            Types.STRING,
            Types.INT,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.INT,
            Types.STRING,
            Types.INT,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.BIG_DEC,
            Types.BIG_DEC
        };
    }

    static String[] customerFields() {
        return new String[] {
            "c_customer_sk",
            "c_customer_id",
            "c_current_cdemo_sk",
            "c_current_hdemo_sk",
            "c_current_addr_sk",
            "c_first_shipto_date_sk",
            "c_first_sales_date_sk",
            "c_salutation",
            "c_first_name",
            "c_last_name",
            "c_preferred_cust_flag",
            "c_birth_day",
            "c_birth_month",
            "c_birth_year",
            "c_birth_country",
            "c_login",
            "c_email_address",
            "c_last_review_date_sk"
        };
    }

    static TypeInformation<?>[] customerTypes() {
        return new TypeInformation<?>[] {
            Types.LONG, Types.STRING, Types.LONG, Types.LONG, Types.LONG, Types.LONG, Types.LONG,
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.INT, Types.INT, Types.INT,
            Types.STRING, Types.STRING, Types.STRING, Types.LONG
        };
    }
}
