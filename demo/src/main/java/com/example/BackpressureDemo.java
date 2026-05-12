package com.example;

// Библиотека реактивного программирования Project Reactor
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

// Работа со временем и потокобезопасными счётчиками
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Демонстрация обратного давления в Project Reactor.
 * Сравнение работы без стратегии защиты и с onBackpressureDrop.
 */
public class BackpressureDemo {

    public static void main(String[] args) throws InterruptedException {
        
        System.out.println("=== ДЕМОНСТРАЦИЯ ОБРАТНОГО ДАВЛЕНИЯ В PROJECT REACTOR ===\n");
        
        // Тест 1: буфер растёт, элементы накапливаются
        System.out.println("1. РАБОТА БЕЗ ОБРАТНОГО ДАВЛЕНИЯ");
        runExperiment(false);
        
        System.out.println("\n" + "=".repeat(50) + "\n");
        
        // Тест 2: с отбрасыванием лишних элементов
        System.out.println("2. РАБОТА С onBackpressureDrop");
        runExperiment(true);
    }
    
    /**
     * Запускает эксперимент на 5 секунд.
     * @param withBackpressure true — включить стратегию Drop, false — без защиты
     */
    private static void runExperiment(boolean withBackpressure) throws InterruptedException {
        
        // Потокобезопасные счётчики для статистики
        AtomicInteger processedCount = new AtomicInteger(0);  // обработано
        AtomicInteger droppedCount = new AtomicInteger(0);    // отброшено
        AtomicInteger emittedCount = new AtomicInteger(0);    // сгенерировано
        
        long startTime = System.currentTimeMillis();
        
        // Генератор: 1 элемент каждую миллисекунду
        Flux<Long> numberGenerator = Flux.interval(Duration.ofMillis(1))
                .doOnNext(i -> emittedCount.incrementAndGet()); // считаем созданные

        // Если включена защита — отбрасываем элементы при переполнении
        if (withBackpressure) {
            numberGenerator = numberGenerator
                    .onBackpressureDrop(item -> droppedCount.incrementAndGet());
        }

        numberGenerator = numberGenerator.publishOn(Schedulers.boundedElastic());
        
        // Работает 5 секунд с задержкой 50 мс на каждый элемент
        numberGenerator
                .take(Duration.ofSeconds(5))
                .subscribe(
                        item -> {
                            try {
                                Thread.sleep(50);  // имитация сложной обработки
                                processedCount.incrementAndGet();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt(); 
                            }
                        },
                        error -> System.err.println("Ошибка: " + error.getMessage()),
                        () -> System.out.println("Поток завершён")
                );
        
        Thread.sleep(5500); // ожидание завершения + запас 500 мс
        
        long endTime = System.currentTimeMillis();
        
        // Вывод статистики
        System.out.println("\n=== СТАТИСТИКА ===");
        System.out.println("Фактическое время работы: " + (endTime - startTime) + " мс");
        System.out.println("Сгенерировано элементов: " + emittedCount.get());
        System.out.println("Обработано элементов: " + processedCount.get());
        System.out.println("Отброшено элементов: " + droppedCount.get());
        
        if (withBackpressure) {
            System.out.println("Эффективность обработки: " + 
                    String.format("%.1f%%", (double) processedCount.get() / emittedCount.get() * 100));
        } else {
            System.out.println("Накопилось в буфере (ожидают обработки): " + 
                    (emittedCount.get() - processedCount.get()));
        }
    }
}
