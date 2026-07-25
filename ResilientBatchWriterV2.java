import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.util.*;

/**
 * Writes items to DynamoDB in batches of <= 25 using AWS SDK v2, ensuring that:
 *  1. Throttled/unprocessed items are retried with exponential backoff.
 *  2. If the whole batch call fails (e.g. validation error on one bad item),
 *     it falls back to individual PutItem calls so only the actual bad
 *     record(s) fail, instead of losing the whole batch of 25.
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

    /**
     * Entry point: takes any number of items, chunks them into batches of 25,
     * and writes them, returning a list of items that ultimately failed
     * (with the exception that caused each failure).
     */
    public List<FailedItem> writeAll(List<Map<String, AttributeValue>> items) {
        List<FailedItem> allFailures = new ArrayList<>();

        for (int i = 0; i < items.size(); i += BATCH_LIMIT) {
            List<Map<String, AttributeValue>> chunk =
                    items.subList(i, Math.min(i + BATCH_LIMIT, items.size()));
            allFailures.addAll(writeBatch(chunk));
        }
        return allFailures;
    }

    /**
     * Writes a single batch (<=25 items). Handles UnprocessedItems retries,
     * and falls back to per-item PutItem if the batch call itself throws.
     */
    private List<FailedItem> writeBatch(List<Map<String, AttributeValue>> batch) {
        List<WriteRequest> writeRequests = new ArrayList<>();
        for (Map<String, AttributeValue> item : batch) {
            writeRequests.add(
                    WriteRequest.builder()
                            .putRequest(PutRequest.builder().item(item).build())
                            .build()
            );
        }

        Map<String, List<WriteRequest>> requestItems = new HashMap<>();
        requestItems.put(tableName, writeRequests);

        try {
            retryUnprocessed(requestItems);
            return Collections.emptyList(); // whole batch succeeded
        } catch (DynamoDbException batchLevelError) {
            // The entire batch was rejected (e.g. one malformed item).
            // Fall back to per-item writes so good records still go through
            // and we can pinpoint exactly which record(s) are bad.
            System.err.println("Batch write failed entirely (" +
                    batchLevelError.getMessage() + "). Falling back to per-item writes.");
            return writeItemsIndividually(batch);
        }
    }

    /**
     * Retries UnprocessedItems returned by BatchWriteItem with exponential backoff.
     * Throws if DynamoDB rejects the whole request (validation-type errors).
     */
    private void retryUnprocessed(Map<String, List<WriteRequest>> requestItems) {
        int attempt = 0;
        while (requestItems != null && !requestItems.isEmpty()) {
            BatchWriteItemRequest request = BatchWriteItemRequest.builder()
                    .requestItems(requestItems)
                    .build();

            BatchWriteItemResponse result = ddbClient.batchWriteItem(request);
            requestItems = result.unprocessedItems();

            if (requestItems != null && !requestItems.isEmpty()) {
                attempt++;
                if (attempt > MAX_RETRIES) {
                    throw new RuntimeException(
                            "Exceeded max retries for unprocessed items after " + MAX_RETRIES + " attempts");
                }
                sleepBackoff(attempt);
            }
        }
    }

    /**
     * Fallback path: write each item individually so a bad record only
     * fails itself, not its neighbors in the batch.
     */
    private List<FailedItem> writeItemsIndividually(List<Map<String, AttributeValue>> batch) {
        List<FailedItem> failures = new ArrayList<>();

        for (Map<String, AttributeValue> item : batch) {
            try {
                PutItemRequest putRequest = PutItemRequest.builder()
                        .tableName(tableName)
                        .item(item)
                        .build();
                ddbClient.putItem(putRequest);
            } catch (Exception e) {
                System.err.println("Item failed individually: " + item + " -> " + e.getMessage());
                failures.add(new FailedItem(item, e));
            }
        }
        return failures;
    }

    private void sleepBackoff(int attempt) {
        try {
            long waitMs = (long) (Math.pow(2, attempt) * 100); // 200ms, 400ms, 800ms...
            Thread.sleep(waitMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    /** Simple holder for a failed item + the exception it failed with. */
    public static class FailedItem {
        public final Map<String, AttributeValue> item;
        public final Exception error;

        public FailedItem(Map<String, AttributeValue> item, Exception error) {
            this.item = item;
            this.error = error;
        }
    }
}
