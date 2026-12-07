package lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import saaf.Inspector;

import java.io.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.HashMap;

import org.apache.commons.csv.*;

import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

public class Load implements
        RequestHandler<Request, HashMap<String, Object>> {

    public static long loadCSV(Path input, Path database)
            throws Exception {

        Class.forName("org.sqlite.JDBC");

        long records = 0;
        int batchSize = 5000;

        String createTable = "CREATE TABLE sales (" +
                "region TEXT, " +
                "country TEXT, " +
                "item_type TEXT, " +
                "sales_channel TEXT, " +
                "order_priority TEXT, " +
                "order_date TEXT, " +
                "order_id INTEGER PRIMARY KEY, " +
                "ship_date TEXT, " +
                "units_sold INTEGER, " +
                "unit_price REAL, " +
                "unit_cost REAL, " +
                "total_revenue REAL, " +
                "total_cost REAL, " +
                "total_profit REAL, " +
                "processing_days INTEGER, " +
                "gross_profit_margin REAL)";

        String insertSQL = "INSERT INTO sales VALUES " +
                "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

        try (Connection conn = DriverManager.getConnection(
                "jdbc:sqlite:" + database.toAbsolutePath())) {

            conn.setAutoCommit(false);

            try (Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("DROP TABLE IF EXISTS sales");
                stmt.executeUpdate(createTable);
            }

            try (
                Reader reader = Files.newBufferedReader(
                        input, StandardCharsets.UTF_8);

                CSVParser parser = CSVFormat.DEFAULT.builder()
                        .setHeader()
                        .setSkipHeaderRecord(true)
                        .setTrim(true)
                        .build()
                        .parse(reader);

                PreparedStatement stmt =
                        conn.prepareStatement(insertSQL)
            ) {

                for (CSVRecord record : parser) {

                    stmt.setString(1, record.get("Region"));
                    stmt.setString(2, record.get("Country"));
                    stmt.setString(3, record.get("Item Type"));
                    stmt.setString(4, record.get("Sales Channel"));
                    stmt.setString(5, record.get("Order Priority"));
                    stmt.setString(6, record.get("Order Date"));

                    stmt.setLong(7, Long.parseLong(
                            record.get("Order ID")));

                    stmt.setString(8, record.get("Ship Date"));

                    stmt.setInt(9, Integer.parseInt(
                            record.get("Units Sold")));

                    stmt.setDouble(10, Double.parseDouble(
                            record.get("Unit Price")));

                    stmt.setDouble(11, Double.parseDouble(
                            record.get("Unit Cost")));

                    stmt.setDouble(12, Double.parseDouble(
                            record.get("Total Revenue")));

                    stmt.setDouble(13, Double.parseDouble(
                            record.get("Total Cost")));

                    stmt.setDouble(14, Double.parseDouble(
                            record.get("Total Profit")));

                    stmt.setInt(15, Integer.parseInt(
                            record.get("Processing Days")));

                    stmt.setDouble(16, Double.parseDouble(
                            record.get("Gross Profit Margin")));

                    stmt.addBatch();
                    records++;

                    if (records % batchSize == 0) {
                        stmt.executeBatch();
                        stmt.clearBatch();
                    }
                }

                stmt.executeBatch();
            }

            conn.commit();
        }

        return records;
    }

    @Override
    public HashMap<String, Object> handleRequest(
            Request request, Context context) {

        Inspector inspector = new Inspector();
        inspector.inspectAll();

        long start = System.nanoTime();

        String bucket = request.getBucketname();
        String filename = request.getFilename();

        String baseName = filename.substring(
                filename.lastIndexOf('/') + 1);

        String outputKey = "java/database/" +
                baseName.replaceFirst("\\.csv$", "") + ".db";

        Path input = null;
        Path database = null;

        long records;
        long databaseBytes;

        try (S3Client s3 = S3Client.create()) {

            input = Files.createTempFile("load-input-", ".csv");
            database = Files.createTempFile("sales-", ".db");

            Files.delete(input);

            s3.getObject(
                    GetObjectRequest.builder()
                            .bucket(bucket)
                            .key(filename)
                            .build(),
                    input);

            records = loadCSV(input, database);
            databaseBytes = Files.size(database);

            s3.putObject(
                    PutObjectRequest.builder()
                            .bucket(bucket)
                            .key(outputKey)
                            .build(),
                    database);

        } catch (Exception e) {
            throw new RuntimeException("Load failed", e);

        } finally {
            try {
                if (input != null) Files.deleteIfExists(input);
                if (database != null) Files.deleteIfExists(database);
            } catch (IOException e) {
                context.getLogger().log(e.toString());
            }
        }

        double seconds =
                (System.nanoTime() - start) / 1_000_000_000.0;

        inspector.inspectAllDeltas();

        HashMap<String, Object> result = inspector.finish();

        result.put("recordsLoaded", records);
        result.put("executionSeconds", seconds);
        result.put("recordsPerSecond", records / seconds);
        result.put("databaseBytes", databaseBytes);
        result.put("outputFile", outputKey);

        return result;
    }

    public static void main(String[] args) throws Exception {

        long start = System.nanoTime();

        Path input = Paths.get(args[0]);
        Path database = Paths.get(args[1]);

        long records = loadCSV(input, database);

        double seconds =
                (System.nanoTime() - start) / 1_000_000_000.0;

        System.out.println("Records loaded: " + records);
        System.out.println("Execution seconds: " + seconds);
        System.out.println("Records per second: " + records / seconds);
        System.out.println("Database bytes: " + Files.size(database));
        System.out.println("Database file: " + database);
    }
}
