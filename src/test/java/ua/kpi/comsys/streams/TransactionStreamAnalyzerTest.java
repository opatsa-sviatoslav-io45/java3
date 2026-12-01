package ua.kpi.comsys.streams;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;


class TransactionStreamAnalyzerTest {

    private TransactionStreamAnalyzer analyzer;

    @BeforeEach
    void setUp() {
        analyzer = new TransactionStreamAnalyzer();
    }

    private Transaction transaction(String amount) {
        return new Transaction("Sender", "Recepient", new BigDecimal(amount), LocalDateTime.now());
    }

    // ==========================================
    // findFirstHighValueTransaction()
    // ==========================================

    @Test
    void findFirstHighValueTransaction_shouldReturnFirstMatchingTransaction() {
        Transaction t1 = transaction("100");
        Transaction t2 = transaction("500");
        Transaction t3 = transaction("1000");

        Optional<Transaction> result =
                analyzer.findFirstHighValueTransaction(
                        Stream.of(t1, t2, t3),
                        new BigDecimal("400")
                );

        assertTrue(result.isPresent());
        assertSame(t2, result.get());
    }

    @Test
    void findFirstHighValueTransaction_shouldReturnEmptyWhenNoTransactionMatches() {
        Optional<Transaction> result =
                analyzer.findFirstHighValueTransaction(
                        Stream.of(transaction("100"), transaction("200")),
                        new BigDecimal("500")
                );

        assertTrue(result.isEmpty());
    }

    @Test
    void findFirstHighValueTransaction_shouldIncludeTransactionEqualToThreshold() {
        Transaction t1 = transaction("100");

        Optional<Transaction> result =
                analyzer.findFirstHighValueTransaction(
                        Stream.of(t1),
                        new BigDecimal("100")
                );

        assertEquals(Optional.of(t1), result);
    }

    @Test
    void findFirstHighValueTransaction_shouldReturnEmptyForEmptyStream() {
        Optional<Transaction> result =
                analyzer.findFirstHighValueTransaction(
                        Stream.empty(),
                        new BigDecimal("100")
                );

        assertTrue(result.isEmpty());
    }

    @Test
    void findFirstHighValueTransaction_shouldThrowWhenStreamIsNull() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstHighValueTransaction(
                        null, new BigDecimal("100")));
    }

    @Test
    void findFirstHighValueTransaction_shouldThrowWhenThresholdIsNull() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.findFirstHighValueTransaction(
                        Stream.empty(), null));
    }

    // ==========================================
    // takeTransactionsUntilBudgetExceeded()
    // ==========================================

    @Test
    void takeTransactionsUntilBudgetExceeded_shouldReturnTransactionsWithinBudget() {
        Transaction t1 = transaction("100");
        Transaction t2 = transaction("200");
        Transaction t3 = transaction("300");

        List<Transaction> result =
                analyzer.takeTransactionsUntilBudgetExceeded(
                        Stream.of(t1, t2, t3),
                        new BigDecimal("250")
                );

        assertEquals(List.of(t1, t2), result);
    }

    @Test
    void takeTransactionsUntilBudgetExceeded_shouldStopAtFirstExceededTransaction() {
        Transaction t1 = transaction("100");
        Transaction t2 = transaction("500");
        Transaction t3 = transaction("50");

        List<Transaction> result =
                analyzer.takeTransactionsUntilBudgetExceeded(
                        Stream.of(t1, t2, t3),
                        new BigDecimal("300")
                );

        assertEquals(List.of(t1), result);
    }

    @Test
    void takeTransactionsUntilBudgetExceeded_shouldIncludeTransactionEqualToBudget() {
        Transaction t1 = transaction("100");

        List<Transaction> result =
                analyzer.takeTransactionsUntilBudgetExceeded(
                        Stream.of(t1),
                        new BigDecimal("100")
                );

        assertEquals(List.of(t1), result);
    }

    @Test
    void takeTransactionsUntilBudgetExceeded_shouldReturnEmptyWhenFirstTransactionExceedsBudget() {
        List<Transaction> result =
                analyzer.takeTransactionsUntilBudgetExceeded(
                        Stream.of(transaction("500"), transaction("100")),
                        new BigDecimal("200")
                );

        assertTrue(result.isEmpty());
    }

    @Test
    void takeTransactionsUntilBudgetExceeded_shouldReturnEmptyForEmptyStream() {
        List<Transaction> result =
                analyzer.takeTransactionsUntilBudgetExceeded(
                        Stream.empty(),
                        new BigDecimal("100")
                );

        assertTrue(result.isEmpty());
    }

    @Test
    void takeTransactionsUntilBudgetExceeded_shouldThrowWhenStreamIsNull() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.takeTransactionsUntilBudgetExceeded(
                        null, new BigDecimal("100")));
    }

    @Test
    void takeTransactionsUntilBudgetExceeded_shouldThrowWhenBudgetIsNull() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.takeTransactionsUntilBudgetExceeded(
                        Stream.empty(), null));
    }

    // ==========================================
    // processBatches()
    // ==========================================

    @Test
    void processBatches_shouldCreateSlidingWindows() {
        Transaction t1 = transaction("10");
        Transaction t2 = transaction("20");
        Transaction t3 = transaction("30");
        Transaction t4 = transaction("40");
        Transaction t5 = transaction("50");

        List<List<Transaction>> result =
                analyzer.processBatches(
                        Stream.of(t1, t2, t3, t4, t5),
                        3,
                        3
                );

        assertEquals(3, result.size());

        assertEquals(List.of(t1, t2, t3), result.get(0));
        assertEquals(List.of(t2, t3, t4), result.get(1));
        assertEquals(List.of(t3, t4, t5), result.get(2));
    }

    @Test
    void processBatches_shouldRespectMaximumNumberOfBatches() {
        List<List<Transaction>> result =
                analyzer.processBatches(
                        Stream.of(
                                transaction("10"),
                                transaction("20"),
                                transaction("30"),
                                transaction("40"),
                                transaction("50")
                        ),
                        2,
                        2
                );

        assertEquals(2, result.size());
    }

    @Test
    void processBatches_shouldHandleBatchSizeOne() {
        Transaction t1 = transaction("10");
        Transaction t2 = transaction("20");

        List<List<Transaction>> result =
                analyzer.processBatches(
                        Stream.of(t1, t2),
                        1,
                        2
                );

        assertEquals(2, result.size());
        assertEquals(List.of(t1), result.get(0));
        assertEquals(List.of(t2), result.get(1));
    }

    @Test
    void processBatches_shouldThrowWhenStreamIsNull() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.processBatches(null, 2, 2));
    }

    @Test
    void processBatches_shouldThrowWhenBatchSizeIsZero() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.processBatches(Stream.empty(), 0, 2));
    }

    @Test
    void processBatches_shouldThrowWhenBatchSizeIsNegative() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.processBatches(Stream.empty(), -1, 2));
    }

    @Test
    void processBatches_shouldThrowWhenMaxBatchesIsZero() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.processBatches(Stream.empty(), 2, 0));
    }

    @Test
    void processBatches_shouldThrowWhenMaxBatchesIsNegative() {
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.processBatches(Stream.empty(), 2, -1));
    }
}
