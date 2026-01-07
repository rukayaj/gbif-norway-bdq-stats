package org.gbifnorway.spark;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.spark.sql.*;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.Column;

import static org.apache.spark.sql.functions.*;

public class MiniGbifTransform {

    private static final Set<String> ISO_CODES = buildIsoCodes();

    public static void main(String[] args) {
        Map<String, String> params = Arrays.stream(args)
                .filter(arg -> arg.startsWith("--"))
                .map(arg -> arg.substring(2))
                .map(arg -> arg.split("=", 2))
                .collect(Collectors.toMap(kv -> kv[0], kv -> kv.length > 1 ? kv[1] : ""));

        String inputPath = params.getOrDefault("input", null);
        String outputValid = params.getOrDefault("output-valid", null);
        String outputInvalid = params.getOrDefault("output-invalid", null);
        String statsPath = params.getOrDefault("stats-output", null);
        String datasetKey = params.getOrDefault("dataset-id", "unknown");
        String runId = params.getOrDefault("run-id", String.valueOf(System.currentTimeMillis()));

        if (inputPath == null || outputValid == null || outputInvalid == null) {
            throw new IllegalArgumentException("Missing --input, --output-valid or --output-invalid arguments.");
        }

        SparkSession spark = SparkSession.builder()
                .appName("MiniGbifTransform")
                .getOrCreate();

        registerCountryCodeUdf(spark);

        Dataset<Row> raw = spark.read()
                .option("header", true)
                .option("sep", "\t")
                .option("multiLine", false)
                .csv(inputPath);

        Dataset<Row> normalized = raw;
        normalized = addColumnIfMissing(normalized, "gbifID",
                hasColumn(normalized, "id") ? col("id") : lit((String) null));
        normalized = addColumnIfMissing(normalized, "datasetKey", lit(datasetKey));
        normalized = addColumnIfMissing(normalized, "scientificName", lit((String) null));
        normalized = addColumnIfMissing(normalized, "countryCode", lit((String) null));
        normalized = addColumnIfMissing(normalized, "basisOfRecord", lit((String) null));
        normalized = addColumnIfMissing(normalized, "decimalLatitude", lit((String) null));
        normalized = addColumnIfMissing(normalized, "decimalLongitude", lit((String) null));
        normalized = addColumnIfMissing(normalized, "eventDate", lit((String) null));

        Column trimmedCountry = upper(trim(col("countryCode")));
        Column normalizedBasis = upper(trim(col("basisOfRecord")));

        Dataset<Row> enriched = normalized
                .withColumn("gbif_id", col("gbifID").cast(DataTypes.StringType))
                .withColumn("dataset_key", col("datasetKey").cast(DataTypes.StringType))
                .withColumn("scientific_name", trim(col("scientificName")))
                .withColumn("country_code", when(trimmedCountry.equalTo(lit("")), null).otherwise(trimmedCountry))
                .withColumn("basis_of_record", normalizedBasis)
                .withColumn("decimal_latitude", col("decimalLatitude").cast(DataTypes.DoubleType))
                .withColumn("decimal_longitude", col("decimalLongitude").cast(DataTypes.DoubleType))
                .withColumn("event_date", to_date(col("eventDate")))
                .withColumn("event_year", year(col("event_date")))
                .withColumn("lat_bucket", floor(col("decimal_latitude")).cast(DataTypes.IntegerType))
                .withColumn("lon_bucket", floor(col("decimal_longitude")).cast(DataTypes.IntegerType))
                .withColumn("taxon_key_hash", sha2(lower(trim(col("scientificName"))), 256))
                .withColumn("is_country_valid", callUDF("isValidCountry", col("country_code")))
                .withColumn("is_latitude_valid",
                        col("decimal_latitude").isNotNull()
                                .and(col("decimal_latitude").between(lit(-90.0), lit(90.0))))
                .withColumn("is_longitude_valid",
                        col("decimal_longitude").isNull()
                                .or(col("decimal_longitude").between(lit(-180.0), lit(180.0))))
                .withColumn("validation_issue",
                        when(not(col("is_country_valid")), lit("INVALID_COUNTRYCODE_STANDARD"))
                                .when(not(col("is_latitude_valid")), lit("INVALID_DECIMALLATITUDE_INRANGE"))
                                .when(not(col("is_longitude_valid")), lit("INVALID_DECIMALLONGITUDE_INRANGE"))
                                .otherwise(null));

        Dataset<Row> projection = enriched.select(
                col("gbif_id"),
                col("dataset_key"),
                col("scientific_name"),
                col("country_code"),
                col("basis_of_record"),
                col("decimal_latitude"),
                col("decimal_longitude"),
                col("event_date"),
                col("event_year"),
                col("lat_bucket"),
                col("lon_bucket"),
                col("taxon_key_hash"),
                col("validation_issue"));

        Dataset<Row> valid = projection.filter(col("validation_issue").isNull())
                .drop("validation_issue")
                .withColumn("run_id", lit(runId));

        Dataset<Row> invalid = projection.filter(col("validation_issue").isNotNull())
                .withColumn("run_id", lit(runId));

        valid.write().mode(SaveMode.Overwrite).parquet(outputValid);
        invalid.write().mode(SaveMode.Overwrite).parquet(outputInvalid);

        long validCount = valid.count();
        long invalidCount = invalid.count();

        Dataset<Row> stats = spark.createDataFrame(
                Arrays.asList(
                        RowFactory.create(datasetKey, runId, validCount, invalidCount)),
                new StructType()
                        .add("dataset_key", DataTypes.StringType, false)
                        .add("run_id", DataTypes.StringType, false)
                        .add("valid_count", DataTypes.LongType, false)
                        .add("invalid_count", DataTypes.LongType, false)
        );

        stats.write().mode(SaveMode.Overwrite).json(statsPath);

        spark.stop();
    }

    private static void registerCountryCodeUdf(SparkSession spark) {
        UDF1<String, Boolean> countryValidator = (String value) -> {
            if (value == null) {
                return false;
            }
            return ISO_CODES.contains(value.trim().toUpperCase(Locale.ROOT));
        };
        spark.udf().register("isValidCountry", countryValidator, DataTypes.BooleanType);
    }

    private static Set<String> buildIsoCodes() {
        Set<String> codes = new HashSet<>();
        codes.addAll(Arrays.stream(Locale.getISOCountries())
                .map(String::toUpperCase)
                .collect(Collectors.toSet()));
        codes.add("XZ");
        codes.add("ZZ");
        return codes;
    }

    private static boolean hasColumn(Dataset<Row> dataset, String columnName) {
        return Arrays.asList(dataset.columns()).contains(columnName);
    }

    private static Dataset<Row> addColumnIfMissing(Dataset<Row> dataset, String columnName, Column defaultColumn) {
        if (!hasColumn(dataset, columnName)) {
            return dataset.withColumn(columnName, defaultColumn);
        }
        return dataset;
    }
}
