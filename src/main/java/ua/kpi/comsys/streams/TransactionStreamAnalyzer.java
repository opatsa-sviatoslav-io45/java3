package ua.kpi.comsys.streams;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Gatherer;
import java.util.stream.Gatherers;
import java.util.stream.Stream;

/**
 * Аналізатор потоку транакцій.
 *
 * <p>Має методи для аналізу потоку транзацкцій, як скінчених та нескінченних
 *
 * @author Sviatoslav Opatsa
 */
public class TransactionStreamAnalyzer {
    
    /**
     * Знаходить першу транзакцію, яка перевищює ліміт {@code threshold}.
     * @param stream потік транзакцій
     * @param threshold ліміт, за яким відбудеться пошук транзакції
     * @throws IllegalArgumentException якщо {@code stream} дорівнює {@code null}
     * @throws IllegalArgumentException якщо {@code threshold} дорівнює {@code null}
     * @return {@link Optional<Transaction>) із знайденою транзакцією,
     *          якщо не знайдено {@link Optional<Transaction>.empty}
     */
    public Optional<Transaction> findFirstHighValueTransaction(Stream<Transaction> stream, BigDecimal threshold) {
        if(stream == null) throw new IllegalArgumentException("stream can't be null");
        if(threshold == null) throw new IllegalArgumentException("maxBudget can't be null");
        
        return stream
            .filter(transaction -> transaction.amount().compareTo(threshold) >= 0)
            .findFirst();
    }

    /**
     * Знаходить транзакції, сума яких не перевищює {@code maxBudget}.
     * 
     * <p> Пошук відбувається у несортованому потоці, якщо в потоці є транзакції
     * в рамках бюджету, функція може повернути порожній список
     * 
     * @param stream потік транзакцій
     * @param maxBudget бюджет транзацій, який не мають перевищіті знайдені транзакції
     * @throws IllegalArgumentException якщо {@code stream} дорівнює {@code null}
     * @throws IllegalArgumentException якщо {@code maxBudget} дорівнює {@code null}
     * @return список із знайденеми транзакціяєми(якщо знайдено)
     */
    public List<Transaction> takeTransactionsUntilBudgetExceeded(Stream<Transaction> stream, BigDecimal maxBudget) {
        if(stream == null) throw new IllegalArgumentException("stream can't be null");
        if(maxBudget == null) throw new IllegalArgumentException("maxBudget can't be null");
        
        return stream.takeWhile((transaction) -> {
                if(maxBudget.subtract(transaction.amount()).compareTo(BigDecimal.ZERO) < 0) {
                    return false;
                }
                return true;
            })
            .toList();
    }

    /**
     * Зібрати транзакції в групах по {@code batchSize}, і узяти до {@code maxBatches} батчів.
     * 
     * 
     * @param stream потік транзакцій
     * @param batchSize розмір одного батчу
     * @param maxBatches максимальна кількість батчів
     * @throws IllegalArgumentException якщо {@code stream} дорівнює {@code null}
     * @throws IllegalArgumentException якщо {@code batchSize} менше або дорівнює {@code 0}
     * @throws IllegalArgumentException якщо {@code maxBatches} менше або дорівнює {@code 0}
     * @return список із батчами транзакцій(список списків транзакцій)
     */
    public List<List<Transaction>> processBatches(Stream<Transaction> stream, int batchSize, int maxBatches) {
        if(stream == null) throw new IllegalArgumentException("stream can't be null");
        if(batchSize <= 0) throw new IllegalArgumentException("batchSize can't be less or equal to zero");
        if(maxBatches <= 0) throw new IllegalArgumentException("maxBatches can't be less or equal to zero");
        
        return  stream.gather(
            Gatherer.<Transaction, ArrayList<Transaction>, List<Transaction>>ofSequential(
                ArrayList::new,

                (window, transaction, downstream) -> {
                    window.add(transaction);

                    if (window.size() == batchSize) {
                        downstream.push(List.copyOf(window));
                        window.remove(0);
                    }

                    return true;
                }
            )
        ).limit(maxBatches).toList();
    }
}

