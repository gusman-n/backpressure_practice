package com.example;

import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

public class BackpressureDemo {

    public static void main(String[] args) throws InterruptedException {

        System.out.println("--- ДЕМОНСТРАЦИЯ ОБРАТНОГО ДАВЛЕНИЯ В PROJECT Reactor ---");

        // Часть 1: БЕЗ ОБРАТНОГО ДАВЛЕНИЯ
        System.out.println("--- РАБОТА БЕЗ ОБРАТНОГО ДАВЛЕНИЯ ---");
        runExperiment(false);

        System.out.println("\n" + ".".repeat(50) + "\n");

        // Часть 2: С ОБРАТНЫМ ДАВЛЕНИЕМ (стратегия DROP)
        System.out.println("--- РАБОТА С onBackpressureDrop ---");
        runExperiment(true);
    }

    private static void runExperiment(boolean withBackpressure) throws InterruptedException {

        AtomicInteger processedCount = new AtomicInteger(0);
        AtomicInteger droppedCount = new AtomicInteger(0);
        AtomicInteger emittedCount = new AtomicInteger(0);

        long startTime = System.currentTimeMillis();

        Flux<Long> numberGenerator = Flux.interval(Duration.ofMillis(1))
                .doOnNext(i -> emittedCount.incrementAndGet());

        if (withBackpressure) {
            numberGenerator = numberGenerator
                    .onBackpressureDrop(item -> droppedCount.incrementAndGet());
        }

        numberGenerator = numberGenerator.publishOn(Schedulers.boundedElastic());

        numberGenerator
                .take(Duration.ofSeconds(5))
                .subscribe(
                        item -> {
                            try {
                                Thread.sleep(90);
                                processedCount.incrementAndGet();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        },
                        error -> System.err.println("Ошибка: " + error.getMessage()),
                        () -> System.out.println("Поток завершен"));

        Thread.sleep(5500);

        long endTime = System.currentTimeMillis();

        System.out.println("--- ИТОГИ ---");
        System.out.println("Время работы: " + (endTime - startTime) + " мс");
        System.out.println("Сгенерировано элементов: " + emittedCount.get());
        System.out.println("Обработано элементов: " + processedCount.get());
        System.out.println("Отброшено элементов: " + droppedCount.get());

        if (withBackpressure) {
            System.out.println("Эффективность обработки: " +
                    String.format("%.2f%%", (double) processedCount.get() / emittedCount.get() * 100));
        } else {
            System.out.println("Накопилось в буфере (ожидает обработки): " +
                    (emittedCount.get() - processedCount.get()));
        }
    }
}