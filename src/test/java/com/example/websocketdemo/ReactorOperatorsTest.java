package com.example.websocketdemo;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;

/**
 * Standalone Reactor operator examples — no Spring context needed.
 *
 * Each test demonstrates a common reactive programming pattern and verifies
 * it with StepVerifier. These are the building blocks used inside the
 * WebSocket handlers.
 */
class ReactorOperatorsTest {

    // -------------------------------------------------------------------------
    // Transformation
    // -------------------------------------------------------------------------

    @Test
    void map_transformsEachElement() {
        Flux<String> result = Flux.just(1, 2, 3)
                .map(n -> "item-" + n);

        StepVerifier.create(result)
                .expectNext("item-1", "item-2", "item-3")
                .verifyComplete();
    }

    @Test
    void flatMap_expandsEachElementIntoFlux() {
        // Each number n expands to n copies of itself
        Flux<Integer> result = Flux.just(1, 2, 3)
                .flatMap(n -> Flux.range(1, n));

        StepVerifier.create(result.sort()) // flatMap is concurrent, sort for determinism
                .expectNext(1, 1, 2, 1, 2, 3)
                .verifyComplete();
    }

    @Test
    void concatMap_preservesOrderWhileExpanding() {
        Flux<String> result = Flux.just("a", "b")
                .concatMap(letter -> Flux.just(letter + "1", letter + "2"));

        StepVerifier.create(result)
                .expectNext("a1", "a2", "b1", "b2")
                .verifyComplete();
    }

    // -------------------------------------------------------------------------
    // Filtering
    // -------------------------------------------------------------------------

    @Test
    void filter_keepsOnlyMatchingElements() {
        Flux<Integer> evens = Flux.range(1, 6)
                .filter(n -> n % 2 == 0);

        StepVerifier.create(evens)
                .expectNext(2, 4, 6)
                .verifyComplete();
    }

    @Test
    void take_limitsNumberOfElements() {
        Flux<Integer> first3 = Flux.range(1, 100).take(3);

        StepVerifier.create(first3)
                .expectNext(1, 2, 3)
                .verifyComplete();
    }

    @Test
    void skip_dropsLeadingElements() {
        Flux<Integer> result = Flux.range(1, 5).skip(3);

        StepVerifier.create(result)
                .expectNext(4, 5)
                .verifyComplete();
    }

    @Test
    void distinct_removsDuplicates() {
        Flux<String> result = Flux.just("a", "b", "a", "c", "b")
                .distinct();

        StepVerifier.create(result)
                .expectNext("a", "b", "c")
                .verifyComplete();
    }

    // -------------------------------------------------------------------------
    // Aggregation
    // -------------------------------------------------------------------------

    @Test
    void collectList_gatherAllItemsIntoMono() {
        Mono<List<Integer>> result = Flux.range(1, 4).collectList();

        StepVerifier.create(result)
                .expectNext(List.of(1, 2, 3, 4))
                .verifyComplete();
    }

    @Test
    void reduce_foldsSteamIntoSingleValue() {
        Mono<Integer> sum = Flux.range(1, 5)
                .reduce(0, Integer::sum);

        StepVerifier.create(sum)
                .expectNext(15)
                .verifyComplete();
    }

    @Test
    void scan_emitsRunningAccumulator() {
        // Running totals: 1, 3, 6, 10, 15
        Flux<Integer> runningSum = Flux.range(1, 5)
                .scan(0, Integer::sum)
                .skip(1); // skip seed

        StepVerifier.create(runningSum)
                .expectNext(1, 3, 6, 10, 15)
                .verifyComplete();
    }

    @Test
    void buffer_batchesElementsIntoLists() {
        Flux<List<Integer>> batches = Flux.range(1, 6).buffer(2);

        StepVerifier.create(batches)
                .expectNext(List.of(1, 2))
                .expectNext(List.of(3, 4))
                .expectNext(List.of(5, 6))
                .verifyComplete();
    }

    // -------------------------------------------------------------------------
    // Combining
    // -------------------------------------------------------------------------

    @Test
    void zip_combinesTwoFluxesElementWise() {
        Flux<String> names  = Flux.just("Alice", "Bob", "Carol");
        Flux<Integer> scores = Flux.just(90, 75, 88);

        Flux<String> result = Flux.zip(names, scores)
                .map(t -> t.getT1() + "=" + t.getT2());

        StepVerifier.create(result)
                .expectNext("Alice=90", "Bob=75", "Carol=88")
                .verifyComplete();
    }

    @Test
    void merge_interleavesTwoFluxesConcurrently() {
        Flux<String> a = Flux.just("A1", "A2");
        Flux<String> b = Flux.just("B1", "B2");

        // merge subscribes to both concurrently; just verify all items arrive
        StepVerifier.create(Flux.merge(a, b))
                .expectNextCount(4)
                .verifyComplete();
    }

    @Test
    void concat_appendsFluxesSequentially() {
        Flux<String> result = Flux.concat(
                Flux.just("first"),
                Flux.just("second"),
                Flux.just("third")
        );

        StepVerifier.create(result)
                .expectNext("first", "second", "third")
                .verifyComplete();
    }

    // -------------------------------------------------------------------------
    // Error handling
    // -------------------------------------------------------------------------

    @Test
    void onErrorReturn_providesDefaultValueOnError() {
        Flux<Integer> result = Flux.just(10, 0, 5)
                .map(n -> {
                    if (n == 0) throw new ArithmeticException("divide by zero");
                    return 100 / n;
                })
                .onErrorReturn(-1);

        StepVerifier.create(result)
                .expectNext(10) // 100/10
                .expectNext(-1) // error replaced by -1
                .verifyComplete();
    }

    @Test
    void onErrorResume_switchesToFallbackFlux() {
        Flux<String> result = Flux.<String>error(new RuntimeException("boom"))
                .onErrorResume(e -> Flux.just("fallback-1", "fallback-2"));

        StepVerifier.create(result)
                .expectNext("fallback-1", "fallback-2")
                .verifyComplete();
    }

    @Test
    void retry_resubscribesOnError() {
        int[] attempts = {0};

        Flux<String> flaky = Flux.defer(() -> {
            attempts[0]++;
            if (attempts[0] < 3) return Flux.error(new RuntimeException("not ready yet"));
            return Flux.just("ok");
        });

        StepVerifier.create(flaky.retry(2))
                .expectNext("ok")
                .verifyComplete();
    }

    // -------------------------------------------------------------------------
    // Timing / Virtual time
    // -------------------------------------------------------------------------

    @Test
    void interval_emitsOnScheduleVerifiedWithVirtualTime() {
        // Without virtual time this would take 2.5 seconds; VirtualTime makes it instant.
        StepVerifier.withVirtualTime(() ->
                        Flux.interval(Duration.ofSeconds(1)).take(3)
                )
                .expectSubscription()
                .expectNoEvent(Duration.ofSeconds(1))
                .expectNext(0L)
                .expectNoEvent(Duration.ofSeconds(1))
                .expectNext(1L)
                .expectNoEvent(Duration.ofSeconds(1))
                .expectNext(2L)
                .verifyComplete();
    }

    @Test
    void delayElements_addsPerElementDelay() {
        StepVerifier.withVirtualTime(() ->
                        Flux.just("a", "b", "c").delayElements(Duration.ofMillis(200))
                )
                .expectSubscription()
                .thenAwait(Duration.ofMillis(600))
                .expectNext("a", "b", "c")
                .verifyComplete();
    }

    @Test
    void window_splitsFluxIntoNestedFluxesBySize() {
        // window(2) creates a Flux<Flux<Integer>>; flatMap collapses it into a Flux<List>
        Flux<List<Integer>> result = Flux.range(1, 6)
                .window(2)
                .flatMap(Flux::collectList);

        StepVerifier.create(result)
                .expectNext(List.of(1, 2))
                .expectNext(List.of(3, 4))
                .expectNext(List.of(5, 6))
                .verifyComplete();
    }

    // -------------------------------------------------------------------------
    // Mono-specific
    // -------------------------------------------------------------------------

    @Test
    void monoZip_combinesTwoMonos() {
        Mono<String> name = Mono.just("Alice");
        Mono<Integer> age  = Mono.just(30);

        Mono<String> result = Mono.zip(name, age)
                .map(t -> t.getT1() + " is " + t.getT2());

        StepVerifier.create(result)
                .expectNext("Alice is 30")
                .verifyComplete();
    }

    @Test
    void monoFlatMap_chainsAsyncOperations() {
        Mono<String> result = Mono.just("user-123")
                .flatMap(id -> Mono.just("profile for " + id)) // simulates DB lookup
                .flatMap(profile -> Mono.just(profile.toUpperCase()));

        StepVerifier.create(result)
                .expectNext("PROFILE FOR USER-123")
                .verifyComplete();
    }

    @Test
    void defaultIfEmpty_substitutesValueWhenMonoIsEmpty() {
        Mono<String> result = Mono.<String>empty()
                .defaultIfEmpty("guest");

        StepVerifier.create(result)
                .expectNext("guest")
                .verifyComplete();
    }
}
