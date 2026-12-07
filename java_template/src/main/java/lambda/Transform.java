package lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;

import saaf.Inspector;

import java.io.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.*;

import org.apache.commons.csv.*;

import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

public class Transform implements
        RequestHandler<Request, HashMap<String, Object>> {

    private static final DateTimeFormatter DATE_FORMAT =
            DateTimeFormatter.ofPattern("M/d/uuuu");

    public static long transformCSV(Path input, Path output)
            throws IOException {

        Set<String> orderIds = new HashSet<>();
        long records = 0;

        try (
            Reader reader = Files.newBufferedReader(
                    input, StandardCharsets.UTF_8);

            CSVParser parser = CSVFormat.DEFAULT.builder()
                    .setHeader()
                    .setSkipHeaderRecord(true)
                    .setTrim(true)
                    .build()
                    .parse(reader);

            Writer writer = Files.newBufferedWriter(
                    output, StandardCharsets.UTF_8);

            CSVPrinter printer = new CSVPrinter(
                    writer, CSVFormat.DEFAULT)
        ) {

            List<String> headers =
                    new ArrayList<>(parser.getHeaderNames());

            headers.add("Processing Days");
            headers.add("Gross Profit Margin");

            printer.printRecord(headers);

            for (CSVRecord record : parser) {

                String orderId = record.get("Order ID");

                // Remove duplicate orders
                if (!orderIds.add(orderId)) {
                    continue;
                }

                LocalDate orderDate = LocalDate.parse(
                        record.get("Order Date"), DATE_FORMAT);

                LocalDate shipDate = LocalDate.parse(
                        record.get("Ship Date"), DATE_FORMAT);

                long processingDays = ChronoUnit.DAYS.between(
                        orderDate, shipDate);

                BigDecimal revenue = new BigDecimal(
                        record.get("Total Revenue"));

                BigDecimal profit = new BigDecimal(
                        record.get("Total Profit"));

                BigDecimal profitMargin = revenue.signum() == 0
                        ? BigDecimal.ZERO.setScale(2)
                        : profit.multiply(BigDecimal.valueOf(100))
                                .divide(revenue, 2,
                                        RoundingMode.HALF_UP);

                List<String> values = new ArrayList<>();

                for (String header : parser.getHeaderNames()) {

                    if (header.equals("Order Date")) {
                        values.add(orderDate.toString());
                    } else if (header.equals("Ship Date")) {
                        values.add(shipDate.toString());
                    } else {
                        values.add(record.get(header));
                    }
                }

                values.add(String.valueOf(processingDays));
                values.add(profitMargin.toPlainString());

                printer.printRecord(values);
                records++;
            }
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
        String outputKey = "java/transformed/" + filename;

        Path input = null;
        Path output = null;

        long records;

        try (S3Client s3 = S3Client.create()) {

            input = Files.createTempFile("sales-input-", ".csv");
            output = Files.createTempFile("sales-output-", ".csv");

            Files.delete(input);

            s3.getObject(
                    GetObjectRequest.builder()
                            .bucket(bucket)
                            .key(filename)
                            .build(),
                    input);

            records = transformCSV(input, output);

            s3.putObject(
                    PutObjectRequest.builder()
                            .bucket(bucket)
                            .key(outputKey)
                            .build(),
                    output);

        } catch (Exception e) {
            throw new RuntimeException("Transform failed", e);

        } finally {
            try {
                if (input != null) Files.deleteIfExists(input);
                if (output != null) Files.deleteIfExists(output);
            } catch (IOException e) {
                context.getLogger().log(e.toString());
            }
        }

        double seconds =
                (System.nanoTime() - start) / 1_000_000_000.0;

        inspector.inspectAllDeltas();

        HashMap<String, Object> result = inspector.finish();

        result.put("recordsProcessed", records);
        result.put("executionSeconds", seconds);
        result.put("recordsPerSecond", records / seconds);
        result.put("outputFile", outputKey);

        return result;
    }

    // Local testing without AWS
    public static void main(String[] args) throws IOException {

        long start = System.nanoTime();

        long records = transformCSV(
                Paths.get(args[0]), Paths.get(args[1]));

        double seconds =
                (System.nanoTime() - start) / 1_000_000_000.0;

        System.out.println("Records processed: " + records);
        System.out.println("Execution seconds: " + seconds);
        System.out.println("Records per second: " + records / seconds);
        System.out.println("Output file: " + args[1]);
    }
}
