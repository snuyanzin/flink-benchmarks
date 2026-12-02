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
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.catalog.ConnectorCatalogTable;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.sources.CsvTableSource;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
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
 * JMH benchmark for TPC-DS query 8. Set {@code dataDirectory} to the directory containing official
 * TPC-DS .dat files.
 */
public class TpcdsQuery8Benchmark extends BenchmarkBase {

    private static final String QUERY =
            "SELECT s_store_name, SUM(ss_net_profit)"
                    + " FROM store_sales, date_dim, store,"
                    + " (SELECT ca_zip FROM ("
                    + " SELECT SUBSTR(ca_zip, 1, 5) ca_zip FROM customer_address"
                    + " WHERE SUBSTR(ca_zip, 1, 5) IN ("
                    + "'24128','57834','13354','15734','78668','76232','62878','45375',"
                    + "'63435','22245','65084','49130','40558','25733','15798','87816',"
                    + "'81096','56458','35474','27156','83926','18840','28286','24676',"
                    + "'37930','77556','27700','45266','94627','62971','20548','23470',"
                    + "'47305','53535','21337','26231','50412','69399','17879','51622',"
                    + "'43848','21195','83921','15559','67853','15126','16021','26233',"
                    + "'53268','10567','91137','76107','11101','59166','38415','61265',"
                    + "'71954','15371','11928','15455','98294','68309','69913','59402',"
                    + "'58263','25782','18119','35942','33282','42029','17920','98359',"
                    + "'15882','45721','60279','18426','64544','25631','43933','37125',"
                    + "'98235','10336','24610','68101','56240','40081','86379','44165',"
                    + "'33515','88190','84093','27068','99076','36634','50308','28577',"
                    + "'39736','33786','71286','26859','55565','98569','70738','19736',"
                    + "'64457','17183','28915','26653','58058','89091','54601','24206',"
                    + "'14328','55253','82136','67897','56529','72305','67473','62377',"
                    + "'22752','57647','62496','41918','36233','86284','54917','22152',"
                    + "'19515','63837','18376','42961','10144','36495','58078','38607',"
                    + "'91110','64147','19430','17043','45200','63981','48425','22351',"
                    + "'30010','21756','14922','14663','77191','60099','29741','36420',"
                    + "'21076','91393','28810','96765','23006','18799','49156','98025',"
                    + "'23932','67467','30450','50298','29178','89360','32754','63089',"
                    + "'87501','87343','29839','30903','81019','18652','73273','25989',"
                    + "'20260','68893','53179','30469','28898','31671','24996','18767',"
                    + "'64034','91068','51798','51200','63193','39516','72550','72325',"
                    + "'51211','23968','86057','10390','85816','45692','65164','21309',"
                    + "'18845','68621','92712','68880','90257','47770','13955','70466',"
                    + "'21286','67875','82636','36446','79994','72823','40162','41367',"
                    + "'41766','22437','58470','11356','76638','68806','25280','67301',"
                    + "'73650','86198','16725','38935','13394','61810','81312','15146',"
                    + "'71791','31016','72013','37126','22744','73134','70372','30431',"
                    + "'39192','35850','56571','67030','22461','88424','88086','14060',"
                    + "'40604','19512','72175','51649','19505','24317','13375','81426',"
                    + "'18270','72425','45748','55307','53672','52867','56575','39127',"
                    + "'30625','10445','39972','74351','26065','83849','42666','96976',"
                    + "'68786','77721','68908','66864','63792','51650','31029','26689',"
                    + "'66708','11376','20004','31880','96451','41248','94898','18383',"
                    + "'60576','38193','48583','13595','76614','24671','46820','82276',"
                    + "'10516','11634','45549','88885','18842','90225','18906','13376',"
                    + "'84935','78890','58943','15765','50016','69035','49448','39371',"
                    + "'41368','33123','83144','14089','94945','73241','19769','47537',"
                    + "'38122','28587','76698','22927','56616','34425','96576','78567',"
                    + "'97789','94983','79077','57855','97189','46081','48033','19849',"
                    + "'28488','28545','72151','69952','43285','26105','76231','15723',"
                    + "'25486','39861','83933','75691','46136','61547','66162','25858',"
                    + "'22246','51949','27385','77610','34322','51061','68100','61860',"
                    + "'13695','44438','90578','96888','58048','99543','73171','56691',"
                    + "'64528','56910','83444','30122','68014','14171','16807','83041',"
                    + "'34102','51103','79777','17871','12305','22685','94167','28709',"
                    + "'35258','57665','71256','57047','11489','31387','68341','78451',"
                    + "'14867','25103','35458','25003','54364','73520','32213','35576'"
                    + ")"
                    + " INTERSECT"
                    + " SELECT ca_zip FROM (SELECT SUBSTR(ca_zip, 1, 5) ca_zip, COUNT(*) cnt"
                    + " FROM customer_address, customer"
                    + " WHERE ca_address_sk = c_current_addr_sk AND c_preferred_cust_flag = 'Y'"
                    + " GROUP BY ca_zip HAVING COUNT(*) > 10) A1) A2) V1"
                    + " WHERE ss_store_sk = s_store_sk AND ss_sold_date_sk = d_date_sk"
                    + " AND d_qoy = 2 AND d_year = 1998"
                    + " AND SUBSTR(s_zip, 1, 2) = SUBSTR(V1.ca_zip, 1, 2)"
                    + " GROUP BY s_store_name ORDER BY s_store_name LIMIT 100";

    public static void main(String[] args) throws RunnerException, CommandLineOptionException {
        Options options =
                new OptionsBuilder()
                        .parent(new CommandLineOptions(args))
                        .verbosity(VerboseMode.NORMAL)
                        .include(".*" + TpcdsQuery8Benchmark.class.getCanonicalName() + ".*")
                        .build();
        new Runner(options).run();
    }

    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public void query8(TpcdsQuery8Context context) throws Exception {
        context.env.execute(context.streamGraph);
    }

    /** Shares one MiniCluster across invocations and plans the query outside the measurement. */
    @State(Scope.Thread)
    public static class TpcdsQuery8Context extends FlinkEnvironmentContext {

        private static final int PARALLELISM = Runtime.getRuntime().availableProcessors();

        @Param({""})
        public String dataDirectory;

        private StreamTableEnvironment tableEnvironment;
        private StreamGraph streamGraph;

        @Override
        protected int getNumberOfSlotsPerTaskManager() {
            return PARALLELISM;
        }

        @Setup(Level.Trial)
        public void registerTables() throws Exception {
            if (dataDirectory == null || dataDirectory.isEmpty()) {
                throw new IllegalArgumentException(
                        "Set dataDirectory to a directory containing the five TPC-DS input files: "
                                + "store_sales.dat, date_dim.dat, store.dat, customer_address.dat, "
                                + "and customer.dat.");
            }
            for (String table :
                    new String[] {
                        "store_sales", "date_dim", "store", "customer_address", "customer"
                    }) {
                Path inputFile = Paths.get(dataDirectory, table + ".dat");
                if (!Files.isRegularFile(inputFile)) {
                    throw new IllegalArgumentException(
                            "Missing TPC-DS input file: " + inputFile.toAbsolutePath());
                }
            }
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);
            env.setParallelism(PARALLELISM);
            env.getConfig().disableObjectReuse();
            tableEnvironment =
                    StreamTableEnvironment.create(env, EnvironmentSettings.inBatchMode());
            registerTable("store_sales", storeSalesFields(), storeSalesTypes());
            registerTable(
                    "date_dim",
                    TpcdsQuery1Benchmark.dateDimFields(),
                    TpcdsQuery1Benchmark.dateDimTypes());
            registerTable(
                    "store", TpcdsQuery1Benchmark.storeFields(), TpcdsQuery1Benchmark.storeTypes());
            registerTable("customer_address", customerAddressFields(), customerAddressTypes());
            registerTable(
                    "customer",
                    TpcdsQuery1Benchmark.customerFields(),
                    TpcdsQuery1Benchmark.customerTypes());
        }

        @Setup(Level.Invocation)
        public void buildStreamGraph() {
            tableEnvironment
                    .toDataStream(tableEnvironment.sqlQuery(QUERY))
                    .sinkTo(new DiscardingSink<>());
            streamGraph = env.getStreamGraph();
        }

        private void registerTable(String table, String[] names, TypeInformation<?>[] types)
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
    }

    private static String[] storeSalesFields() {
        return new String[] {
            "ss_sold_date_sk",
            "ss_sold_time_sk",
            "ss_item_sk",
            "ss_customer_sk",
            "ss_cdemo_sk",
            "ss_hdemo_sk",
            "ss_addr_sk",
            "ss_store_sk",
            "ss_promo_sk",
            "ss_ticket_number",
            "ss_quantity",
            "ss_wholesale_cost",
            "ss_list_price",
            "ss_sales_price",
            "ss_ext_discount_amt",
            "ss_ext_sales_price",
            "ss_ext_wholesale_cost",
            "ss_ext_list_price",
            "ss_ext_tax",
            "ss_coupon_amt",
            "ss_net_paid",
            "ss_net_paid_inc_tax",
            "ss_net_profit"
        };
    }

    private static TypeInformation<?>[] storeSalesTypes() {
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
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC,
            Types.BIG_DEC
        };
    }

    private static String[] customerAddressFields() {
        return new String[] {
            "ca_address_sk",
            "ca_address_id",
            "ca_street_number",
            "ca_street_name",
            "ca_street_type",
            "ca_suite_number",
            "ca_city",
            "ca_county",
            "ca_state",
            "ca_zip",
            "ca_country",
            "ca_gmt_offset",
            "ca_location_type"
        };
    }

    private static TypeInformation<?>[] customerAddressTypes() {
        return new TypeInformation<?>[] {
            Types.LONG,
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
            Types.STRING
        };
    }
}
