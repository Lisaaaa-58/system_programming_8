package org.example;

import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class Main {
    private final ExecutorService executorService;

    public Main() {
        this.executorService = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
    }

    public Main(int threadPoolSize) {
        this.executorService = Executors.newFixedThreadPool(threadPoolSize);
    }

    // Синхронное копирование с использованием NIO
    public void synchronousNioCopy(String sourcePath, String destPath) throws IOException {
        Path source = Paths.get(sourcePath);
        Path destination = Paths.get(destPath);

        // Проверяем существование исходного файла
        if (!Files.exists(source)) {
            throw new NoSuchFileException("Исходный файл не существует: " + sourcePath);
        }

        // Создаем директорию назначения, если она не существует
        Files.createDirectories(destination.getParent());

        // Копируем файл с использованием NIO
        Files.copy(source, destination, StandardCopyOption.REPLACE_EXISTING);
        System.out.println("✓ Синхронно скопирован: " + source.getFileName() + " -> " + destPath);
    }

    // Асинхронное копирование с использованием NIO
    public CompletableFuture<Void> asynchronousNioCopy(String sourcePath, String destPath) {
        return CompletableFuture.runAsync(() -> {
            try {
                Path source = Paths.get(sourcePath);
                Path destination = Paths.get(destPath);

                if (!Files.exists(source)) {
                    throw new NoSuchFileException("Исходный файл не существует: " + sourcePath);
                }

                Files.createDirectories(destination.getParent());
                Files.copy(source, destination, StandardCopyOption.REPLACE_EXISTING);
                System.out.println("✓ Асинхронно скопирован: " + source.getFileName() + " -> " + destPath);
            } catch (IOException e) {
                throw new RuntimeException("Ошибка асинхронного копирования: " + e.getMessage(), e);
            }
        }, executorService);
    }

    // Синхронное последовательное копирование нескольких файлов
    public long synchronousCopyAll(List<Pair<String, String>> filePairs) {
        System.out.println("\n=== СИНХРОННОЕ NIO КОПИРОВАНИЕ ===");
        long startTime = System.currentTimeMillis();

        for (int i = 0; i < filePairs.size(); i++) {
            Pair<String, String> pair = filePairs.get(i);
            String source = pair.getFirst();
            String dest = pair.getSecond();
            System.out.println("Синхронное копирование " + (i + 1) + "/" + filePairs.size() + ": " + Paths.get(source).getFileName());
            try {
                synchronousNioCopy(source, dest);
            } catch (IOException e) {
                System.err.println("Ошибка при синхронном копировании: " + e.getMessage());
            }
        }

        return System.currentTimeMillis() - startTime;
    }

    // Асинхронное параллельное копирование нескольких файлов
    public long asynchronousCopyAll(List<Pair<String, String>> filePairs) throws InterruptedException {
        System.out.println("\n=== АСИНХРОННОЕ NIO КОПИРОВАНИЕ ===");
        long startTime = System.currentTimeMillis();

        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (int i = 0; i < filePairs.size(); i++) {
            Pair<String, String> pair = filePairs.get(i);
            String source = pair.getFirst();
            String dest = pair.getSecond();
            System.out.println("Асинхронное копирование " + (i + 1) + "/" + filePairs.size() + ": " + Paths.get(source).getFileName());

            CompletableFuture<Void> future = asynchronousNioCopy(source, dest);
            futures.add(future);
        }

        // Ждем завершения всех задач
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        return System.currentTimeMillis() - startTime;
    }

    // Копирование с отслеживанием прогресса (для больших файлов)
    public void copyWithProgress(String sourcePath, String destPath) throws IOException {
        Path source = Paths.get(sourcePath);
        Path destination = Paths.get(destPath);

        Files.createDirectories(destination.getParent());

        // Используем Files.walk для рекурсивного копирования директорий
        if (Files.isDirectory(source)) {
            try (Stream<Path> stream = Files.walk(source)) {
                stream.forEach(sourceFile -> {
                    try {
                        if (Files.isRegularFile(sourceFile)) {
                            Path relativePath = source.relativize(sourceFile);
                            Path destFile = destination.resolve(relativePath);
                            Files.createDirectories(destFile.getParent());
                            Files.copy(sourceFile, destFile, StandardCopyOption.REPLACE_EXISTING);
                            System.out.println("Скопирован: " + relativePath);
                        }
                    } catch (IOException e) {
                        throw new RuntimeException("Ошибка при копировании файла: " + e.getMessage(), e);
                    }
                });
            }
        } else {
            Files.copy(source, destination, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    // Создание тестовых файлов с использованием NIO
    public void createTestFiles() throws IOException {
        List<String> testFiles = List.of("nio_test1.txt", "nio_test2.txt", "large_file.txt");

        for (String fileName : testFiles) {
            Path file = Paths.get(fileName);
            if (!Files.exists(file)) {
                String content = "Тестовый файл для NIO копирования: " + fileName + "\n" +
                        "Время создания: " + LocalDateTime.now() + "\n" +
                        "Строка данных 1\n" +
                        "Строка данных 2\n" +
                        "Данные для заполнения файла ".repeat(1000);

                Files.writeString(file, content, StandardOpenOption.CREATE);
                long size = Files.size(file);
                System.out.println("Создан тестовый файл: " + fileName + " (" + size + " байт)");
            }
        }

        // Создаем тестовую директорию с файлами
        Path testDir = Paths.get("test_directory");
        if (!Files.exists(testDir)) {
            Files.createDirectories(testDir);
            for (int i = 1; i <= 3; i++) {
                Path dirFile = testDir.resolve("file" + i + ".txt");
                Files.writeString(dirFile, "Файл " + i + " в директории", StandardOpenOption.CREATE);
            }
            System.out.println("Создана тестовая директория: test_directory");
        }
    }

    // Метод для демонстрации других возможностей NIO
    public void demonstrateNioFeatures() {
        System.out.println("\n=== ДЕМОНСТРАЦИЯ ВОЗМОЖНОСТЕЙ NIO ===");

        Path testFile = Paths.get("nio_test1.txt");

        try {
            // Получение информации о файле
            System.out.println("Информация о файле " + testFile.getFileName() + ":");
            System.out.println("  Размер: " + Files.size(testFile) + " байт");
            System.out.println("  Время изменения: " + Files.getLastModifiedTime(testFile));
            System.out.println("  Владелец: " + Files.getOwner(testFile));

            try {
                System.out.println("  Права доступа: " + Files.getPosixFilePermissions(testFile));
            } catch (UnsupportedOperationException e) {
                System.out.println("  Права доступа: POSIX не поддерживается в этой файловой системе");
            }

            // Чтение атрибутов
            BasicFileAttributes attrs = Files.readAttributes(testFile, BasicFileAttributes.class);
            System.out.println("  Атрибуты:");
            System.out.println("    isDirectory: " + attrs.isDirectory());
            System.out.println("    isRegularFile: " + attrs.isRegularFile());
            System.out.println("    isSymbolicLink: " + attrs.isSymbolicLink());
            System.out.println("    size: " + attrs.size());
            System.out.println("    creationTime: " + attrs.creationTime());
            System.out.println("    lastModifiedTime: " + attrs.lastModifiedTime());

        } catch (Exception e) {
            System.out.println("Ошибка при получении информации о файле: " + e.getMessage());
        }
    }

    // Закрытие ExecutorService
    public void shutdown() {
        executorService.shutdown();
    }

    // Вспомогательный класс Pair
    public static class Pair<F, S> {
        private final F first;
        private final S second;

        public Pair(F first, S second) {
            this.first = first;
            this.second = second;
        }

        public F getFirst() {
            return first;
        }

        public S getSecond() {
            return second;
        }
    }

    // Основная функция
    public static void main(String[] args) {
        Main nioCopier = new Main();

        try {
            // Создаем тестовые файлы
            nioCopier.createTestFiles();

            // Демонстрируем возможности NIO
            nioCopier.demonstrateNioFeatures();

            // Списки файлов для копирования
            List<Pair<String, String>> syncPairs = List.of(
                    new Pair<>("nio_test1.txt", "output/sync_nio_copy1.txt"),
                    new Pair<>("nio_test2.txt", "output/sync_nio_copy2.txt")
            );

            List<Pair<String, String>> asyncPairs = List.of(
                    new Pair<>("nio_test1.txt", "output/async_nio_copy1.txt"),
                    new Pair<>("nio_test2.txt", "output/async_nio_copy2.txt")
            );

            // Синхронное копирование
            long syncTime = nioCopier.synchronousCopyAll(syncPairs);
            System.out.println("Время синхронного NIO копирования: " + syncTime + "ms");

            // Пауза между тестами
            Thread.sleep(1000);

            // Асинхронное копирование
            long asyncTime = nioCopier.asynchronousCopyAll(asyncPairs);
            System.out.println("Время асинхронного NIO копирования: " + asyncTime + "ms");

            // Сравнение результатов
            System.out.println("\n=== РЕЗУЛЬТАТЫ СРАВНЕНИЯ NIO ===");
            System.out.println("Синхронное копирование: " + syncTime + "ms");
            System.out.println("Асинхронное копирование: " + asyncTime + "ms");

            long difference = syncTime - asyncTime;
            double speedup = asyncTime > 0 ? (double) syncTime / asyncTime : 0.0;

            if (asyncTime < syncTime) {
                System.out.println("Асинхронное копирование быстрее на: " + difference + "ms");
                System.out.println("Ускорение: " + String.format("%.2f", speedup) + "x");
            } else if (asyncTime > syncTime) {
                System.out.println("Синхронное копирование быстрее на: " + (-difference) + "ms");
                System.out.println("Замедление: " + String.format("%.2f", 1.0 / speedup) + "x");
            } else {
                System.out.println("Время выполнения одинаковое");
            }

            // Проверяем целостность копий
            System.out.println("\n=== ПРОВЕРКА ЦЕЛОСТНОСТИ NIO КОПИЙ ===");
            checkNioFileIntegrity("nio_test1.txt", "output/sync_nio_copy1.txt", "Синхронная NIO копия 1");
            checkNioFileIntegrity("nio_test2.txt", "output/sync_nio_copy2.txt", "Синхронная NIO копия 2");
            checkNioFileIntegrity("nio_test1.txt", "output/async_nio_copy1.txt", "Асинхронная NIO копия 1");
            checkNioFileIntegrity("nio_test2.txt", "output/async_nio_copy2.txt", "Асинхронная NIO копия 2");

            // Демонстрация копирования директории
            System.out.println("\n=== КОПИРОВАНИЕ ДИРЕКТОРИИ ===");
            long dirCopyTime = measureTimeMillis(() -> {
                try {
                    nioCopier.copyWithProgress("test_directory", "output/copied_directory");
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            System.out.println("Время копирования директории: " + dirCopyTime + "ms");

            // Расширенные примеры
            advancedNioExamples();

        } catch (Exception e) {
            System.out.println("Ошибка: " + e.getMessage());
            e.printStackTrace();
        } finally {
            nioCopier.shutdown();
        }
    }

    // Функция проверки целостности с использованием NIO
    public static void checkNioFileIntegrity(String originalPath, String copyPath, String description) {
        try {
            Path original = Paths.get(originalPath);
            Path copy = Paths.get(copyPath);

            if (!Files.exists(copy)) {
                System.out.println("✗ " + description + ": файл не существует");
                return;
            }

            String originalContent = Files.readString(original);
            String copyContent = Files.readString(copy);

            if (originalContent.equals(copyContent)) {
                System.out.println("✓ " + description + ": успешно");
            } else {
                System.out.println("✗ " + description + ": содержимое не совпадает");
                System.out.println("  Оригинал: " + Files.size(original) + " байт, Копия: " + Files.size(copy) + " байт");
            }
        } catch (Exception e) {
            System.out.println("✗ " + description + ": ошибка проверки - " + e.getMessage());
        }
    }

    // Расширенные примеры использования NIO
    public static void advancedNioExamples() {
        Main nioCopier = new Main();

        System.out.println("\n=== РАСШИРЕННЫЕ ВОЗМОЖНОСТИ NIO ===");

        try {
            // Создание временного файла
            Path tempFile = Files.createTempFile("nio_example_", ".txt");
            Files.writeString(tempFile, "Временный файл созданный через NIO");
            System.out.println("Создан временный файл: " + tempFile);

            // Копирование с фильтрацией
            Path sourceDir = Paths.get("test_directory");
            Path targetDir = Paths.get("output/filtered_copy");

            if (Files.exists(sourceDir)) {
                try (Stream<Path> stream = Files.walk(sourceDir)) {
                    List<Path> txtFiles = stream
                            .filter(Files::isRegularFile)
                            .filter(path -> path.toString().endsWith(".txt"))
                            .collect(Collectors.toList());

                    for (Path sourceFile : txtFiles) {
                        Path relative = sourceDir.relativize(sourceFile);
                        Path targetFile = targetDir.resolve(relative);
                        Files.createDirectories(targetFile.getParent());
                        Files.copy(sourceFile, targetFile, StandardCopyOption.REPLACE_EXISTING);
                        System.out.println("Отфильтрованное копирование: " + relative);
                    }
                }
            }

            // Удаление временного файла
            Files.deleteIfExists(tempFile);
            System.out.println("Временный файл удален");

        } catch (Exception e) {
            System.out.println("Ошибка в расширенных примерах: " + e.getMessage());
        } finally {
            nioCopier.shutdown();
        }
    }

    // Вспомогательный метод для измерения времени выполнения
    public static long measureTimeMillis(Runnable action) {
        long startTime = System.currentTimeMillis();
        action.run();
        return System.currentTimeMillis() - startTime;
    }
}