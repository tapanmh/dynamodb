import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.util.*;

/**
 * Writes items to DynamoDB in batches of <= 25.
 *  - Retries UnprocessedItems (throttling) with exponential backoff.
 *  - Falls back to individual PutItem calls if the whole batch is rejected
 *    (e.g. one malformed item), so only the actual bad record(s) fail.
 */
public class ResilientBatchWriterV2 {

    private static final int BATCH_LIMIT = 25;
    private static final int MAX_RETRIES = 5;

    private final DynamoDbClient ddbClient;
    private final String tableName;

    public ResilientBatchWriterV2(DynamoDbClient ddbClient, String tableName) {
        this.ddbClient = ddbClient;
        this.tableName = tableName;
    }

    /** Chunks items into batches of 25 and writes each; returns any items that failed. */
    public List<FailedItem> writeAll(List<Map<String, AttributeValue>> items) {
        List<FailedItem> failures = new ArrayList<>();
        for (int i = 0; i < items.size(); i += BATCH_LIMIT) {
            failures.addAll(writeBatch(items.subList(i, Math.min(i + BATCH_LIMIT, items.size()))));
        }
        return failures;
    }

    private List<FailedItem> writeBatch(List<Map<String, AttributeValue>> batch) {
        List<WriteRequest> writeRequests = new ArrayList<>();
        for (Map<String, AttributeValue> item : batch) {
            writeRequests.add(WriteRequest.builder()
                    .putRequest(PutRequest.builder().item(item).build())
                    .build());
        }
        Map<String, List<WriteRequest>> remaining = new HashMap<>(Map.of(tableName, writeRequests));

        try {
            for (int attempt = 0; !remaining.isEmpty(); attempt++) {
                if (attempt > 0) sleepBackoff(attempt);
                if (attempt > MAX_RETRIES) {
                    throw new RuntimeException("Exceeded max retries for unprocessed items");
                }
                BatchWriteItemResponse response = ddbClient.batchWriteItem(
                        BatchWriteItemRequest.builder().requestItems(remaining).build());
                remaining = response.unprocessedItems();
            }
            return Collections.emptyList(); // whole batch succeeded

        } catch (DynamoDbException | RuntimeException e) {
            // Batch-level rejection (bad item) or retries exhausted -> isolate item-by-item.
            System.err.println("Batch write failed (" + e.getMessage() + "), retrying items individually.");
            return writeItemsIndividually(batch);
        }
    }

    private List<FailedItem> writeItemsIndividually(List<Map<String, AttributeValue>> batch) {
        List<FailedItem> failures = new ArrayList<>();
        for (Map<String, AttributeValue> item : batch) {
            try {
                ddbClient.putItem(PutItemRequest.builder().tableName(tableName).item(item).build());
            } catch (Exception e) {
                System.err.println("Item failed individually: " + item + " -> " + e.getMessage());
                failures.add(new FailedItem(item, e));
            }
        }
        return failures;
    }

    private void sleepBackoff(int attempt) {
        try {
            Thread.sleep((long) (Math.pow(2, attempt) * 100)); // 200ms, 400ms, 800ms...
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    public static class FailedItem {
        public final Map<String, AttributeValue> item;
        public final Exception error;

        public FailedItem(Map<String, AttributeValue> item, Exception error) {
            this.item = item;
            this.error = error;
        }
    }
}
