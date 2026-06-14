import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.ArrayList;
import java.util.List;

public class ObservableTest {
    private static int testsPassed = 0;
    private static int testsFailed = 0;

    // Вспомогательный класс для тестирования
    static class TestObserver<T> implements Observer<T> {
        List<T> items = new ArrayList<>();
        Throwable error = null;
        boolean completed = false;

        @Override
        public void onNext(T item) {
            items.add(item);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onComplete() {
            completed = true;
        }
    }

    public static void main(String[] args) {
        System.out.println("Запуск тестов\n");

        testBasicSubscription();
        testJustOperator();
        testMapOperator();
        testFilterOperator();
        testMapAndFilterCombination();
        testErrorHandling();
        testSubscribeOnIOScheduler();
        testObserveOnSingleScheduler();
        testFlatMapOperator();
        testErrorInMap();
        testComputationScheduler();
        testDisposable();
        testNestedOperators();
        testEmptyObservable();
        testChainWithError();

        System.out.println("\nРезультаты тестирования");
        System.out.println("Пройдено: " + testsPassed);
        System.out.println("Провалено: " + testsFailed);
        System.out.println("Всего: " + (testsPassed + testsFailed));

        if (testsFailed == 0) {
            System.out.println("\nВсе тесты успешно пройдены!");
        } else {
            System.out.println("\nЕсть проваленные тесты!");
        }
    }

    private static void assertTrue(String testName, boolean condition) {
        if (condition) {
            System.out.println(testName + " - PASSED");
            testsPassed++;
        } else {
            System.out.println(testName + " - FAILED");
            testsFailed++;
        }
    }

    private static void assertEq(String testName, Object expected, Object actual) {
        boolean condition;
        if (expected == null && actual == null) {
            condition = true;
        } else if (expected != null) {
            condition = expected.equals(actual);
        } else {
            condition = false;
        }

        if (condition) {
            System.out.println(testName + " - PASSED (expected: " + expected + ")");
            testsPassed++;
        } else {
            System.out.println(testName + " - FAILED (expected: " + expected + ", actual: " + actual + ")");
            testsFailed++;
        }
    }

    private static void assertEqInt(String testName, int expected, int actual) {
        if (expected == actual) {
            System.out.println(testName + " - PASSED (expected: " + expected + ")");
            testsPassed++;
        } else {
            System.out.println(testName + " - FAILED (expected: " + expected + ", actual: " + actual + ")");
            testsFailed++;
        }
    }

    // Тест 1
    private static void testBasicSubscription() {
        System.out.println("1. Тест базовой подписки:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.create(new Observable.OnSubscribe<Integer>() {
            @Override
            public void subscribe(Observer<Integer> obs) {
                obs.onNext(1);
                obs.onNext(2);
                obs.onComplete();
            }
        });

        observable.subscribe(observer);

        assertEqInt("Количество полученных элементов", 2, observer.items.size());
        assertEq("Первый элемент", 1, observer.items.get(0));
        assertEq("Второй элемент", 2, observer.items.get(1));
        assertTrue("Флаг завершения", observer.completed);
        System.out.println();
    }

    // Тест 2
    private static void testJustOperator() {
        System.out.println("2. Тест оператора just:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.just(1, 2, 3);
        observable.subscribe(observer);

        assertEqInt("Количество элементов", 3, observer.items.size());
        assertEq("Первый элемент", 1, observer.items.get(0));
        assertEq("Второй элемент", 2, observer.items.get(1));
        assertEq("Третий элемент", 3, observer.items.get(2));
        assertTrue("Флаг завершения", observer.completed);
        System.out.println();
    }

    // Тест 3
    private static void testMapOperator() {
        System.out.println("3. Тест оператора map:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.just(1, 2, 3);
        Observable<Integer> mapped = observable.map(new Function<Integer, Integer>() {
            @Override
            public Integer apply(Integer x) {
                return x * 2;
            }
        });
        mapped.subscribe(observer);

        assertEqInt("Количество элементов", 3, observer.items.size());
        assertEq("Первый элемент", 2, observer.items.get(0));
        assertEq("Второй элемент", 4, observer.items.get(1));
        assertEq("Третий элемент", 6, observer.items.get(2));
        System.out.println();
    }

    // Тест 4
    private static void testFilterOperator() {
        System.out.println("4. Тест оператора filter:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.just(1, 2, 3, 4, 5);
        Observable<Integer> filtered = observable.filter(new Predicate<Integer>() {
            @Override
            public boolean test(Integer x) {
                return x % 2 == 0;
            }
        });
        filtered.subscribe(observer);

        assertEqInt("Количество элементов", 2, observer.items.size());
        assertEq("Первый элемент", 2, observer.items.get(0));
        assertEq("Второй элемент", 4, observer.items.get(1));
        System.out.println();
    }

    // Тест 5
    private static void testMapAndFilterCombination() {
        System.out.println("5. Тест комбинации map и filter:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.just(1, 2, 3, 4, 5);
        Observable<Integer> result = observable
                .filter(new Predicate<Integer>() {
                    @Override
                    public boolean test(Integer x) {
                        return x > 2;
                    }
                })
                .map(new Function<Integer, Integer>() {
                    @Override
                    public Integer apply(Integer x) {
                        return x * 10;
                    }
                });
        result.subscribe(observer);

        assertEqInt("Количество элементов", 3, observer.items.size());
        assertEq("Первый элемент", 30, observer.items.get(0));
        assertEq("Второй элемент", 40, observer.items.get(1));
        assertEq("Третий элемент", 50, observer.items.get(2));
        System.out.println();
    }

    // Тест 6
    private static void testErrorHandling() {
        System.out.println("6. Тест обработки ошибок:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.create(new Observable.OnSubscribe<Integer>() {
            @Override
            public void subscribe(Observer<Integer> obs) {
                obs.onNext(1);
                obs.onError(new RuntimeException("Test error"));
                obs.onNext(2);
            }
        });

        observable.subscribe(observer);

        assertEqInt("Количество полученных элементов", 1, observer.items.size());
        assertEq("Первый элемент", 1, observer.items.get(0));
        assertTrue("Есть ошибка", observer.error != null);
        assertEq("Сообщение об ошибке", "Test error", observer.error.getMessage());
        System.out.println();
    }

    // Тест 7
    private static void testSubscribeOnIOScheduler() {
        System.out.println("7. Тест subscribeOn с IO Scheduler:");
        try {
            final TestObserver<Integer> observer = new TestObserver<>();
            final Thread mainThread = Thread.currentThread();
            final Thread[] emissionThread = new Thread[1];

            Observable<Integer> observable = Observable.create(new Observable.OnSubscribe<Integer>() {
                @Override
                public void subscribe(Observer<Integer> obs) {
                    emissionThread[0] = Thread.currentThread();
                    obs.onNext(1);
                    obs.onComplete();
                }
            }).subscribeOn(Schedulers.io());

            observable.subscribe(observer);
            Thread.sleep(100);

            assertTrue("Эмиссия в другом потоке", emissionThread[0] != mainThread);
            assertEq("Получен элемент", 1, observer.items.get(0));
        } catch (InterruptedException e) {
            assertTrue("Тест прерван", false);
        }
        System.out.println();
    }

    // Тест 8
    private static void testObserveOnSingleScheduler() {
        System.out.println("8. Тест observeOn с Single Scheduler:");
        try {
            final TestObserver<Integer> observer = new TestObserver<>();
            final Thread emissionThread = Thread.currentThread();
            final Thread[] observationThread = new Thread[1];

            Observable<Integer> observable = Observable.create(new Observable.OnSubscribe<Integer>() {
                @Override
                public void subscribe(Observer<Integer> obs) {
                    obs.onNext(1);
                    obs.onComplete();
                }
            }).observeOn(Schedulers.single());

            observable.subscribe(new Observer<Integer>() {
                @Override
                public void onNext(Integer item) {
                    observationThread[0] = Thread.currentThread();
                    observer.onNext(item);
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

            Thread.sleep(100);

            assertTrue("Наблюдение в другом потоке", observationThread[0] != emissionThread);
            assertEq("Получен элемент", 1, observer.items.get(0));
        } catch (InterruptedException e) {
            assertTrue("Тест прерван", false);
        }
        System.out.println();
    }

    // Тест 9
    private static void testFlatMapOperator() {
        System.out.println("9. Тест flatMap оператора:");
        try {
            final TestObserver<String> observer = new TestObserver<>();

            Observable<String> observable = Observable.just("A", "B")
                    .flatMap(new Function<String, Observable<String>>() {
                        @Override
                        public Observable<String> apply(String letter) {
                            return Observable.just(letter + "1", letter + "2");
                        }
                    });

            observable.subscribe(observer);
            Thread.sleep(100);

            assertEqInt("Количество элементов", 4, observer.items.size());
            assertTrue("Содержит A1", observer.items.contains("A1"));
            assertTrue("Содержит A2", observer.items.contains("A2"));
            assertTrue("Содержит B1", observer.items.contains("B1"));
            assertTrue("Содержит B2", observer.items.contains("B2"));
            assertTrue("Флаг завершения", observer.completed);
        } catch (InterruptedException e) {
            assertTrue("Тест прерван", false);
        }
        System.out.println();
    }

    // Тест 10
    private static void testErrorInMap() {
        System.out.println("10. Тест ошибки в map:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.just(1, 2, 3)
                .map(new Function<Integer, Integer>() {
                    @Override
                    public Integer apply(Integer x) {
                        if (x == 2) throw new RuntimeException("Map error");
                        return x;
                    }
                });

        observable.subscribe(observer);

        assertEqInt("Количество элементов", 1, observer.items.size());
        assertEq("Первый элемент", 1, observer.items.get(0));
        assertTrue("Есть ошибка", observer.error != null);
        assertEq("Сообщение об ошибке", "Map error", observer.error.getMessage());
        System.out.println();
    }

    // Тест 11
    private static void testComputationScheduler() {
        System.out.println("11. Тест Computation Scheduler:");
        try {
            final TestObserver<Integer> observer = new TestObserver<>();
            final CountDownLatch latch = new CountDownLatch(10);

            Observable<Integer> source = Observable.create(new Observable.OnSubscribe<Integer>() {
                @Override
                public void subscribe(Observer<Integer> obs) {
                    for (int i = 1; i <= 10; i++) {
                        obs.onNext(i);
                    }
                    obs.onComplete();
                }
            });

            Observable<Integer> withScheduler = source.subscribeOn(Schedulers.computation());
            Observable<Integer> mapped = withScheduler.map(new Function<Integer, Integer>() {
                @Override
                public Integer apply(Integer x) {
                    latch.countDown();
                    return x * 2;
                }
            });

            mapped.subscribe(observer);

            boolean completed = latch.await(2, TimeUnit.SECONDS);
            assertTrue("Все элементы обработаны", completed);
            assertEqInt("Количество элементов", 10, observer.items.size());
        } catch (InterruptedException e) {
            assertTrue("Тест прерван", false);
        }
        System.out.println();
    }

    // Тест 12
    private static void testDisposable() {
        System.out.println("12. Тест отмены подписки (Disposable):");
        try {
            final TestObserver<Integer> observer = new TestObserver<>();

            Observable<Integer> observable = Observable.create(new Observable.OnSubscribe<Integer>() {
                @Override
                public void subscribe(Observer<Integer> obs) {
                    for (int i = 0; i < 1000; i++) {
                        try {
                            Thread.sleep(1);
                            obs.onNext(i);
                        } catch (InterruptedException e) {
                            break;
                        }
                    }
                    obs.onComplete();
                }
            });

            Disposable disposable = observable.subscribe(observer);
            Thread.sleep(50);
            disposable.dispose();
            Thread.sleep(100);

            assertTrue("Подписка отменена", disposable.isDisposed());
            assertTrue("Получено меньше 1000 элементов", observer.items.size() < 1000);
        } catch (InterruptedException e) {
            assertTrue("Тест прерван", false);
        }
        System.out.println();
    }

    // Тест 13
    private static void testNestedOperators() {
        System.out.println("13. Тест вложенных операторов:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.just(1, 2, 3, 4, 5, 6);
        Observable<Integer> result = observable
                .filter(new Predicate<Integer>() {
                    @Override
                    public boolean test(Integer x) {
                        return x > 2;
                    }
                })
                .map(new Function<Integer, Integer>() {
                    @Override
                    public Integer apply(Integer x) {
                        return x * 3;
                    }
                })
                .filter(new Predicate<Integer>() {
                    @Override
                    public boolean test(Integer x) {
                        return x < 15;
                    }
                });
        result.subscribe(observer);

        assertEqInt("Количество элементов", 3, observer.items.size());
        assertEq("Первый элемент", 9, observer.items.get(0));
        assertEq("Второй элемент", 12, observer.items.get(1));
        System.out.println();
    }

    // Тест 14
    private static void testEmptyObservable() {
        System.out.println("14. Тест пустого Observable:");
        final TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.create(new Observable.OnSubscribe<Integer>() {
            @Override
            public void subscribe(Observer<Integer> obs) {
                obs.onComplete();
            }
        });

        observable.subscribe(observer);

        assertEqInt("Количество элементов", 0, observer.items.size());
        assertTrue("Флаг завершения", observer.completed);
        System.out.println();
    }

    // Тест 15
    private static void testChainWithError() {
        System.out.println("15. Тест цепочки с ошибкой:");
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.just(1, 2, 3, 4, 5)
                .filter(new Predicate<Integer>() {
                    @Override
                    public boolean test(Integer x) {
                        return x > 1;
                    }
                })
                .map(new Function<Integer, Integer>() {
                    @Override
                    public Integer apply(Integer x) {
                        if (x == 3) throw new RuntimeException("Error at 3");
                        return x * 10;
                    }
                });

        observable.subscribe(observer);

        assertEqInt("Количество элементов", 1, observer.items.size());
        assertEq("Первый элемент", 20, observer.items.get(0));
        assertTrue("Есть ошибка", observer.error != null);
        assertEq("Сообщение об ошибке", "Error at 3", observer.error.getMessage());
        System.out.println();
    }
}