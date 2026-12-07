package lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import saaf.Inspector;

import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

public class Query implements
        RequestHandler<Request, HashMap<String, Object>> {

    public static HashMap<String, Object> queryDatabase(
            Path database) throws Exception {

        Class.forName("org.sqlite.JDBC");

        HashMap<String, Object> results = new HashMap<>();

        try (Connection conn = DriverManager.getConnection(
                "jdbc:sqlite:" + database.toAbsolutePath());
             Statement stmt = conn.createStatement()) {

            // Query 1: Total revenue by country
            long start = System.nanoTime();

            Map<String, Double> revenueByCountry =
                    new LinkedHashMap<>();

            try (ResultSet rs = stmt.executeQuery(
                    "SELECT country, SUM(total_revenue) AS revenue " +
                    "FROM sales GROUP BY country " +
                    "ORDER BY revenue DESC")) {

                while (rs.next()) {
                    revenueByCountry.put(
                            rs.getString("country"),
                            rs.getDouble("revenue"));
                }
            }

            results.put("revenueByCountry", revenueByCountry);
            results.put("revenueQuerySeconds",
                    (System.nanoTime() - start) / 1e9);

            // Query 2: Average profit margin
            start = System.nanoTime();

            try (ResultSet rs = stmt.executeQuery(
                    "SELECT AVG(gross_profit_margin) AS margin " +
                    "FROM sales")) {

                if (rs.next()) {
                    results.put("averageProfitMargin",
                            rs.getDouble("margin"));
                }
            }

            results.put("marginQuerySeconds",
                    (System.nanoTime() - start) / 1e9);

            // Query 3: Number of orders by region
            start = System.nanoTime();

            Map<String, Long> ordersByRegion =
                    new LinkedHashMap<>();

            try (ResultSet rs = stmt.executeQuery(
                    "SELECT region, COUNT(*) AS orders " +
                    "FROM sales GROUP BY region " +
                    "ORDER BY region")) {

                while (rs.next()) {
                    ordersByRegion.put(
                            rs.getString("region"),
                            rs.getLong("orders"));
                }
            }

            results.put("ordersByRegion", ordersByRegion);
            results.put("regionQuerySeconds",
                    (System.nanoTime() - start) / 1e9);

            // Query 4: Full table retrieval benchmark
            start = System.nanoTime();

            long rows = 0;
            long bytes = 0;

            try (ResultSet rs = stmt.executeQuery(
                    "SELECT * FROM sales")) {

                int columns =
                        rs.getMetaData().getColumnCount();

                while (rs.next()) {

                    for (int i = 1; i <= columns; i++) {

                        String value = rs.getString(i);

                        if (value != null) {
                            bytes += value.getBytes(
                                    StandardCharsets.UTF_8).length;
                        }
                    }

                    rows++;
                }
            }

            double scanSeconds =
                    (System.nanoTime() - start) / 1e9;

            results.put("rowsRetrieved", rows);
            results.put("bytesRetrieved", bytes);
            results.put("fullScanSeconds", scanSeconds);
            results.put("rowsPerSecond", rows / scanSeconds);
            results.put("kilobytesPerSecond",
                    (bytes / 1000.0) / scanSeconds);
        }

        return results;
    }

    @Override
    public HashMap<String, Object> handleRequest(
            Request request, Context context) {

        Inspector inspector = new Inspector();
        inspector.inspectAll();

        long start = System.nanoTime();

        Path database = null;

        HashMap<String, Object> queryResults;

        try (S3Client s3 = S3Client.create()) {

            database = Files.createTempFile("query-", ".db");

            Files.delete(database);

            s3.getObject(
                    GetObjectRequest.builder()
                            .bucket(request.getBucketname())
                            .key(request.getFilename())
                            .build(),
                    database);

            queryResults = queryDatabase(database);

        } catch (Exception e) {
            throw new RuntimeException("Query failed", e);

        } finally {
            try {
                if (database != null) {
                    Files.deleteIfExists(database);
                }
            } catch (Exception e) {
                context.getLogger().log(e.toString());
            }
        }

        double seconds =
                (System.nanoTime() - start) / 1e9;

        inspector.inspectAllDeltas();

        HashMap<String, Object> result = inspector.finish();

        result.putAll(queryResults);
        result.put("executionSeconds", seconds);

        return result;
    }

    public static void main(String[] args) throws Exception {

        long start = System.nanoTime();

        HashMap<String, Object> results =
                queryDatabase(Paths.get(args[0]));

        results.put("executionSeconds",
                (System.nanoTime() - start) / 1e9);

        for (Map.Entry<String, Object> entry :
                results.entrySet()) {

            System.out.println(
                    entry.getKey() + ": " + entry.getValue());
        }
    }
}
