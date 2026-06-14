import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class Observable<T> {
    private final OnSubscribe<T> onSubscribe;

    @FunctionalInterface
    public interface OnSubscribe<T> {
        void subscribe(Observer<T> observer);
    }

    private Observable(OnSubscribe<T> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    // Создание Observable через create
    public static <T> Observable<T> create(OnSubscribe<T> onSubscribe) {
        return new Observable<>(onSubscribe);
    }

    // Подписка
    public Disposable subscribe(Observer<T> observer) {
        SimpleDisposable disposable = new SimpleDisposable();
        try {
            onSubscribe.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (!disposable.isDisposed()) {
                        observer.onNext(item);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (!disposable.isDisposed()) {
                        observer.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    if (!disposable.isDisposed()) {
                        observer.onComplete();
                    }
                }
            });
        } catch (Throwable t) {
            observer.onError(t);
        }
        return disposable;
    }

    // Вспомогательный метод для создания Observable из значений
    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(observer -> {
            for (T item : items) {
                observer.onNext(item);
            }
            observer.onComplete();
        });
    }

    // Оператор map
    public <R> Observable<R> map(Function<T, R> mapper) {
        return create(observer -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        R mapped = mapper.apply(item);
                        observer.onNext(mapped);
                    } catch (Throwable t) {
                        observer.onError(t);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    observer.onError(t);
                }

                @Override
                public void onComplete() {
                    observer.onComplete();
                }
            });
        });
    }

    // Оператор filter
    public Observable<T> filter(Predicate<T> predicate) {
        return create(observer -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        if (predicate.test(item)) {
                            observer.onNext(item);
                        }
                    } catch (Throwable t) {
                        observer.onError(t);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    observer.onError(t);
                }

                @Override
                public void onComplete() {
                    observer.onComplete();
                }
            });
        });
    }

    // Оператор flatMap
    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return create(observer -> {
            AtomicInteger pending = new AtomicInteger(1);
            AtomicBoolean hasError = new AtomicBoolean(false);
            AtomicBoolean completed = new AtomicBoolean(false);
            List<Disposable> disposables = new ArrayList<>();

            Disposable mainDisposable = subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        Observable<R> nested = mapper.apply(item);
                        pending.incrementAndGet();

                        Disposable d = nested.subscribe(new Observer<R>() {
                            @Override
                            public void onNext(R value) {
                                if (!hasError.get()) {
                                    observer.onNext(value);
                                }
                            }

                            @Override
                            public void onError(Throwable t) {
                                if (hasError.compareAndSet(false, true)) {
                                    observer.onError(t);
                                }
                            }

                            @Override
                            public void onComplete() {
                                if (pending.decrementAndGet() == 0 && completed.get() && !hasError.get()) {
                                    observer.onComplete();
                                }
                            }
                        });
                        disposables.add(d);
                    } catch (Throwable t) {
                        if (hasError.compareAndSet(false, true)) {
                            observer.onError(t);
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (hasError.compareAndSet(false, true)) {
                        observer.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    completed.set(true);
                    if (pending.decrementAndGet() == 0 && !hasError.get()) {
                        observer.onComplete();
                    }
                }
            });

            disposables.add(mainDisposable);
        });
    }

    // subscribeOn - подписка на указанном шедулере
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(observer -> {
            scheduler.execute(() -> {
                onSubscribe.subscribe(observer);
            });
        });
    }

    // observeOn - наблюдение на указанном шедулере
    public Observable<T> observeOn(Scheduler scheduler) {
        return create(observer -> {
            onSubscribe.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    scheduler.execute(() -> observer.onNext(item));
                }

                @Override
                public void onError(Throwable t) {
                    scheduler.execute(() -> observer.onError(t));
                }

                @Override
                public void onComplete() {
                    scheduler.execute(() -> observer.onComplete());
                }
            });
        });
    }

    // Простая реализация Disposable
    private static class SimpleDisposable implements Disposable {
        private volatile boolean disposed = false;

        @Override
        public void dispose() {
            disposed = true;
        }

        @Override
        public boolean isDisposed() {
            return disposed;
        }
    }
}