import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/*
ПРАКТИКА: СЕМАФОР С ПАРКОВКОЙ ПОТОКОВ
План:
Реализовать семафор, допускающий одновременный вход N потоков в критическую секцию.
Вместо активного ожидания использовать LockSupport.park/unpark.
Обеспечить честный порядок (FIFO) через очередь ожидающих.
Поддержать цепочку пробуждений: освободивший поток будит следующий, если есть свободные разрешения.

Требования: JDK 17+, без Maven и внешних зависимостей.
Не использовать synchronized, Semaphore, AQS и готовые lock-классы.
AtomicInteger, AtomicReference, LockSupport и ConcurrentLinkedQueue разрешены.

ОБЩИЙ КОНТРАКТ
acquire() захватывает одно разрешение; если разрешений нет — поток паркуется.
release() освобождает одно разрешение и будит ожидающий поток, если он есть.
Разрешений может быть больше одного; семафор с permits=1 эквивалентен мьютексу.
Ожидание не прерывается по interrupt: статус нужно восстановить после захвата.
Порядок FIFO относится к регистрации в очереди, а не к моменту вызова acquire().

ШАГ 1. БАЗОВАЯ РЕАЛИЗАЦИЯ
Использовать AtomicInteger для счётчика разрешений.
acquire(): если permits > 0, CAS-декремент и вход. Иначе — регистрация в очереди и park.
release(): инкремент permits и unpark головы очереди.
После успешного захвата: если permits > 0 и очередь не пуста — unpark следующего (цепочка).

ШАГ 2. ОБРАБОТКА INTERRUPT
При park() проверять Thread.interrupted(), запоминать статус.
После успешного acquire() восстанавливать interrupt через current.interrupt().

ШАГ 3. ПРОВЕРКИ
Запустить basicTest: несколько потоков инкрементируют счётчик под семафором.
Запустить fairnessTest: проверить, что порядок захвата соответствует FIFO.
Запустить interruptTest: interrupt не отменяет ожидание, статус сохраняется.

Из каталога с файлом:
java SemaphoreWorkshop.java help
java SemaphoreWorkshop.java basic
java SemaphoreWorkshop.java fairness
java SemaphoreWorkshop.java interrupt
java SemaphoreWorkshop.java all
*/
public class SemaphoreWorkshop {
    interface Semaphore {
        void acquire();
        void release();
    }

    static final class ParkingSemaphore implements Semaphore {
        private final AtomicInteger permits;
        private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();

        ParkingSemaphore(int permits) {
            if (permits < 0) throw new IllegalArgumentException("permits < 0: " + permits);
            this.permits = new AtomicInteger(permits);
        }

        public void acquire() {
            Thread current = Thread.currentThread();
            boolean interrupted = false;
            waiters.add(current);
            while (true) {
                if (waiters.peek() == current) {
                    int p;
                    while ((p = permits.get()) > 0) {
                        if (permits.compareAndSet(p, p - 1)) {
                            waiters.poll();
                            if (permits.get() > 0) {
                                Thread next = waiters.peek();
                                if (next != null) LockSupport.unpark(next);
                            }
                            if (interrupted) current.interrupt();
                            return;
                        }
                    }
                }
                while (waiters.peek() != current || permits.get() == 0) {
                    LockSupport.park(this);
                    if (Thread.interrupted()) {
                        interrupted = true;
                    }
                }
            }
        }

        public void release() {
            permits.incrementAndGet();
            Thread head = waiters.peek();
            if (head != null) {
                LockSupport.unpark(head);
            }
        }
    }

    private static UnsupportedOperationException todo(int step) {
        return new UnsupportedOperationException("Сначала выполните шаг " + step);
    }

    // ===== Готовая обвязка. Ниже менять код для выполнения заданий не нужно. =====
    private static final long TIMEOUT_MS = 10_000;
    private static final class Counter { long value; }
    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
    private static Thread launch(String name, AtomicReference<Throwable> failure,
                                 Runnable action) {
        Thread t = new Thread(() -> {
            try { action.run(); }
            catch (Throwable e) { failure.compareAndSet(null, e); }
        }, name);
        t.setDaemon(true);
        t.start();
        return t;
    }
    private static void joinAll(List<Thread> threads, AtomicReference<Throwable> failure)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
        for (Thread t : threads) {
            while (t.isAlive() && failure.get() == null) {
                long left = deadline - System.nanoTime();
                if (left <= 0) throw new AssertionError("Таймаут: проверьте протокол ожидания");
                t.join(Math.min(100, Math.max(1, TimeUnit.NANOSECONDS.toMillis(left))));
            }
            if (failure.get() != null) throw new AssertionError("Ошибка в рабочем потоке", failure.get());
        }
    }
    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(TIMEOUT_MS, TimeUnit.MILLISECONDS))
                throw new AssertionError("Таймаут сигнала");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Обвязка прервана", e);
        }
    }

    private static void basicTest(Semaphore semaphore, int permits, int threadCount) throws Exception {
        Counter counter = new Counter();
        AtomicInteger inside = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        int iterations = 10_000;
        for (int i = 0; i < threadCount; i++) {
            threads.add(launch("counter-" + i, failure, () -> {
                await(start);
                for (int j = 0; j < iterations; j++) {
                    semaphore.acquire();
                    try {
                        int count = inside.incrementAndGet();
                        try {
                            require(count <= permits, "Превышено число одновременных входов: " + count + " > " + permits);
                            long old = counter.value;
                            if ((j & 255) == 0) Thread.yield();
                            counter.value = old + 1;
                        } finally { inside.decrementAndGet(); }
                    } finally { semaphore.release(); }
                }
            }));
        }
        start.countDown();
        joinAll(threads, failure);
        require(counter.value == (long) threadCount * iterations, "Потеря обновлений");
        System.out.println("OK: счётчик=" + counter.value + ", потоков=" + threadCount + ", permits=" + permits);
    }

    private static void fairnessTest(Semaphore semaphore) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(3);
        CountDownLatch acquired = new CountDownLatch(3);
        List<Integer> order = new ArrayList<>();
        Object orderLock = new Object();

        semaphore.acquire();
        try {
            Thread t1 = launch("fair-1", failure, () -> {
                ready.countDown();
                semaphore.acquire();
                try {
                    synchronized (orderLock) { order.add(1); }
                    acquired.countDown();
                } finally { semaphore.release(); }
            });
            Thread t2 = launch("fair-2", failure, () -> {
                ready.countDown();
                semaphore.acquire();
                try {
                    synchronized (orderLock) { order.add(2); }
                    acquired.countDown();
                } finally { semaphore.release(); }
            });
            Thread t3 = launch("fair-3", failure, () -> {
                ready.countDown();
                semaphore.acquire();
                try {
                    synchronized (orderLock) { order.add(3); }
                    acquired.countDown();
                } finally { semaphore.release(); }
            });
            await(ready);
            Thread.sleep(100);
        } finally {
            semaphore.release();
        }
        joinAll(List.of(t1, t2, t3), failure);
        require(acquired.getCount() == 0, "Не все потоки захватили семафор");
        synchronized (orderLock) {
            require(order.size() == 3, "Не все потоки записали порядок");
            require(order.get(0) == 1 && order.get(1) == 2 && order.get(2) == 3,
                    "Нарушен порядок FIFO: " + order);
        }
        System.out.println("OK: порядок захвата=" + order);
    }

    private static void interruptTest(Semaphore semaphore) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch attempting = new CountDownLatch(1);
        CountDownLatch acquired = new CountDownLatch(1);
        semaphore.acquire();
        Thread waiter;
        try {
            waiter = launch("interrupted-waiter", failure, () -> {
                attempting.countDown();
                semaphore.acquire();
                try {
                    require(Thread.currentThread().isInterrupted(), "Статус interrupt потерян");
                    acquired.countDown();
                } finally { semaphore.release(); }
            });
            await(attempting);
            waiter.interrupt();
            require(!acquired.await(50, TimeUnit.MILLISECONDS), "Вход при занятом семафоре");
        } finally {
            semaphore.release();
        }
        joinAll(List.of(waiter), failure);
        require(acquired.getCount() == 0, "Ожидающий не получил разрешение");
        System.out.println("OK: interrupt не отменил ожидание, статус сохранён");
    }

    private static void runStep(String step) throws Exception {
        switch (step) {
            case "basic" -> {
                Semaphore s = new ParkingSemaphore(3);
                basicTest(s, 3, 8);
            }
            case "fairness" -> {
                Semaphore s = new ParkingSemaphore(1);
                fairnessTest(s);
            }
            case "interrupt" -> {
                Semaphore s = new ParkingSemaphore(1);
                interruptTest(s);
            }
            default -> throw new IllegalArgumentException("Неизвестный шаг: " + step);
        }
    }

    public static void main(String[] args) throws Exception {
        String command = args.length == 0 ? "help" : args[0];
        if (command.equals("help")) {
            System.out.println("Задания и инструкции находятся в комментарии в начале файла.");
            System.out.println("java SemaphoreWorkshop.java basic|fairness|interrupt|all");
            return;
        }
        LockSupport.unpark(null);
        if (command.equals("all")) {
            for (String step : new String[] {"basic", "fairness", "interrupt"}) {
                System.out.println("=== " + step + " ===");
                runStep(step);
            }
        } else runStep(command);
    }
}