package ua.kpi.comsys.streams;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

public class TransactionStreamAnalyzer {

    // Знайти першу транзакцію, що перевищує заданий ліміт
    public Optional<Transaction> findFirstHighValueTransaction(Stream<Transaction> stream, BigDecimal threshold) { ... }

    // Вибрати транзакції зі стріму, поки їхня сума 
    // не перевищує ліміт
    public List<Transaction> takeTransactionsUntilBudgetExceeded(Stream<Transaction> stream, BigDecimal maxBudget) { ... }

    // Кастомний Gatherer для розбиття нескінченного стріма
    // на фіксовані вікна (батчі) розміром batchSize 
    // з обмеженням кількості батчів
    public List<List<Transaction>> processBatches(Stream<Transaction> stream, int batchSize, int maxBatches) { ... }
}

