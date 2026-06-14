import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Schedulers {

    public static Scheduler io() {
        return IoScheduler.INSTANCE;
    }

    public static Scheduler computation() {
        return ComputationScheduler.INSTANCE;
    }

    public static Scheduler single() {
        return SingleScheduler.INSTANCE;
    }

    // IO Scheduler - CachedThreadPool
    private static class IoScheduler implements Scheduler {
        static final IoScheduler INSTANCE = new IoScheduler();
        private final ExecutorService executor = Executors.newCachedThreadPool();

        @Override
        public void execute(Runnable task) {
            executor.execute(task);
        }

        @Override
        public Worker createWorker() {
            return new IoWorker();
        }

        private class IoWorker implements Worker {
            @Override
            public void schedule(Runnable task) {
                executor.execute(task);
            }

            @Override
            public void dispose() {
                // Не завершаем глобальный пул
            }
        }
    }

    // Computation Scheduler - FixedThreadPool (число ядер)
    private static class ComputationScheduler implements Scheduler {
        static final ComputationScheduler INSTANCE = new ComputationScheduler();
        private final ExecutorService executor = Executors.newFixedThreadPool(
                Runtime.getRuntime().availableProcessors()
        );

        @Override
        public void execute(Runnable task) {
            executor.execute(task);
        }

        @Override
        public Worker createWorker() {
            return new ComputationWorker();
        }

        private class ComputationWorker implements Worker {
            @Override
            public void schedule(Runnable task) {
                executor.execute(task);
            }

            @Override
            public void dispose() {
                // Не завершаем глобальный пул
            }
        }
    }

    // Single Scheduler - один поток
    private static class SingleScheduler implements Scheduler {
        static final SingleScheduler INSTANCE = new SingleScheduler();
        private final ExecutorService executor = Executors.newSingleThreadExecutor();

        @Override
        public void execute(Runnable task) {
            executor.execute(task);
        }

        @Override
        public Worker createWorker() {
            return new SingleWorker();
        }

        private class SingleWorker implements Worker {
            @Override
            public void schedule(Runnable task) {
                executor.execute(task);
            }

            @Override
            public void dispose() {
                // Не завершаем глобальный пул
            }
        }
    }
}