package ua.kpi.comsys.streams;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.stream.Gatherers;
import java.util.stream.Stream;

public class TransactionStreamAnalyzer {
    
    public Optional<Transaction> findFirstHighValueTransaction(Stream<Transaction> stream, BigDecimal threshold) {
        if (stream == null) throw new IllegalArgumentException("stream can't be null");
        if (threshold == null) throw new IllegalArgumentException("maxBudget can't be null");
        
        return stream
            .filter(transaction -> transaction.amount().compareTo(threshold) >= 0)
            .findFirst();
    }


    public List<Transaction> takeTransactionsUntilBudgetExceeded(Stream<Transaction> stream, BigDecimal maxBudget) {
        if (stream == null) throw new IllegalArgumentException("stream can't be null");
        if (maxBudget == null) throw new IllegalArgumentException("maxBudget can't be null");
        
        return stream.takeWhile((transaction) -> {
                if(maxBudget.subtract(transaction.amount()).compareTo(BigDecimal.ZERO) < 0) {
                    return false;
                }
                return true;
            })
            .toList();
    }


    public List<List<Transaction>> processBatches(Stream<Transaction> stream, int batchSize, int maxBatches) {
        if (stream == null) throw new IllegalArgumentException("stream can't be null");
        if(batchSize <= 0 ) throw new IllegalArgumentException("batchSize can't be less or equal to zero");
        if(maxBatches <= 0 ) throw new IllegalArgumentException("maxBatches can't be less or equal to zero");
        
        return stream.gather(Gatherers.windowSliding(batchSize))
                .toList().subList(0, maxBatches);
    }
}

