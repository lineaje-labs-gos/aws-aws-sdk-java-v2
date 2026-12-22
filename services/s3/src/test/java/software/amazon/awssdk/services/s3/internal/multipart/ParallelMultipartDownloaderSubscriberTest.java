/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
 * A copy of the License is located at
 *
 *  http://aws.amazon.com/apache2.0
 *
 * or in the "license" file accompanying this file. This file is distributed
 * on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing
 * permissions and limitations under the License.
 */

package software.amazon.awssdk.services.s3.internal.multipart;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static software.amazon.awssdk.services.s3.multipart.S3MultipartExecutionAttribute.MULTIPART_DOWNLOAD_RESUME_CONTEXT;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

/**
 * Unit tests for {@link ParallelMultipartDownloaderSubscriber} using a mocked {@link S3AsyncClient}, so each test controls
 * when each part request completes. For tests against a real client and HTTP server, see
 * {@link ParallelMultipartDownloaderSubscriberWiremockTest}.
 *
 * <p>Most tests complete part 1 themselves, while later parts complete immediately. This makes the remaining parts finish
 * inside part 1's callback, before it returns.
 */
class ParallelMultipartDownloaderSubscriberTest {
    private static final String ETAG = "\"etag\"";
    private static final int TOTAL_PARTS = 3;
    private static final long OBJECT_SIZE = TOTAL_PARTS * 10L;

    private S3AsyncClient s3;
    private CompletableFuture<GetObjectResponse> firstPartFuture;
    private List<Integer> requestedParts;

    @BeforeEach
    void setUp() {
        s3 = mock(S3AsyncClient.class);
        firstPartFuture = new CompletableFuture<>();
        requestedParts = new ArrayList<>();
    }

    /**
     * Total parts, and max in-flight parts. When max in-flight is lower than total parts, the later parts' transformers are
     * delivered one at a time from earlier parts' callbacks, rather than all at subscribe time.
     */
    private static Stream<Arguments> multipartConfigurations() {
        return Stream.of(Arguments.of(2, 2),
                         Arguments.of(4, 4),
                         Arguments.of(4, 2));
    }

    @ParameterizedTest(name = "{0} parts, max {1} in flight")
    @MethodSource("multipartConfigurations")
    void onNext_whenRemainingPartsFinishInsideFirstPartCallback_completesWithFirstPartResponse(
        int totalParts, int maxInFlightParts) {
        stubPartResponses(totalParts);
        CompletableFuture<GetObjectResponse> resultFuture = new CompletableFuture<>();
        ParallelMultipartDownloaderSubscriber subscriber =
            new ParallelMultipartDownloaderSubscriber(s3, GetObjectRequest.builder().bucket("b").key("k").build(),
                                                      resultFuture, maxInFlightParts);
        subscriber.onSubscribe(new SynchronousTransformerSubscription(subscriber));

        GetObjectResponse firstPartResponse = partResponse(1, totalParts);
        firstPartFuture.complete(firstPartResponse);

        assertThat(requestedParts).containsExactlyInAnyOrder(allParts(totalParts));
        assertThat(resultFuture).isCompletedWithValue(firstPartResponse);
    }

    @ParameterizedTest(name = "{0} parts, max {1} in flight")
    @MethodSource("multipartConfigurations")
    void onNext_whenRemainingPartsFinishInsideFirstPartCallback_recordsFirstPartInResumeContext(
        int totalParts, int maxInFlightParts) {
        stubPartResponses(totalParts);
        MultipartDownloadResumeContext ctx = new MultipartDownloadResumeContext();
        GetObjectRequest request =
            GetObjectRequest.builder()
                            .bucket("b")
                            .key("k")
                            .overrideConfiguration(c -> c.putExecutionAttribute(MULTIPART_DOWNLOAD_RESUME_CONTEXT, ctx))
                            .build();
        CompletableFuture<GetObjectResponse> resultFuture = new CompletableFuture<>();

        // Snapshot the context at the moment the download completes, which is when a pause would read it.
        AtomicReference<List<Integer>> completedPartsAtCompletion = new AtomicReference<>();
        AtomicReference<GetObjectResponse> contextResponseAtCompletion = new AtomicReference<>();
        AtomicReference<Integer> contextTotalPartsAtCompletion = new AtomicReference<>();
        resultFuture.whenComplete((r, t) -> {
            completedPartsAtCompletion.set(new ArrayList<>(ctx.completedParts()));
            contextResponseAtCompletion.set(ctx.response());
            contextTotalPartsAtCompletion.set(ctx.totalParts());
        });

        ParallelMultipartDownloaderSubscriber subscriber =
            new ParallelMultipartDownloaderSubscriber(s3, request, resultFuture, maxInFlightParts);
        subscriber.onSubscribe(new SynchronousTransformerSubscription(subscriber));

        GetObjectResponse firstPartResponse = partResponse(1, totalParts);
        firstPartFuture.complete(firstPartResponse);

        // Resume context assertions first, so they are checked even if the result is wrong.
        assertThat(completedPartsAtCompletion.get()).containsExactlyInAnyOrder(allParts(totalParts));
        assertThat(contextResponseAtCompletion.get()).isSameAs(firstPartResponse);
        assertThat(contextTotalPartsAtCompletion.get()).isEqualTo(totalParts);
        assertThat(resultFuture).isCompletedWithValue(firstPartResponse);
    }

    @Test
    void onNext_whenSinglePartObject_completesWithResponseAndLeavesResumeContextEmpty() {
        stubPartResponses(1);
        MultipartDownloadResumeContext ctx = new MultipartDownloadResumeContext();
        GetObjectRequest request =
            GetObjectRequest.builder()
                            .bucket("b")
                            .key("k")
                            .overrideConfiguration(c -> c.putExecutionAttribute(MULTIPART_DOWNLOAD_RESUME_CONTEXT, ctx))
                            .build();
        CompletableFuture<GetObjectResponse> resultFuture = new CompletableFuture<>();
        ParallelMultipartDownloaderSubscriber subscriber =
            new ParallelMultipartDownloaderSubscriber(s3, request, resultFuture, 4);
        subscriber.onSubscribe(new SynchronousTransformerSubscription(subscriber));

        GetObjectResponse singlePartResponse = GetObjectResponse.builder().eTag(ETAG).contentLength(10L).build();
        firstPartFuture.complete(singlePartResponse);

        assertThat(requestedParts).containsExactly(1);
        assertThat(resultFuture).isCompletedWithValue(singlePartResponse);
        assertThat(ctx.completedParts()).isEmpty();
        assertThat(ctx.response()).isNull();
        assertThat(ctx.totalParts()).isNull();
    }

    @Test
    void onNext_whenFirstPartCompletes_storesResponseAndPartCountBeforeListingPartOne() {
        stubPartResponses(TOTAL_PARTS);
        HookedResumeContext ctx = new HookedResumeContext();
        AtomicReference<GetObjectResponse> responseWhenPartOneListed = new AtomicReference<>();
        AtomicReference<Integer> partCountWhenPartOneListed = new AtomicReference<>();
        ctx.beforeAddingPart = part -> {
            if (part == 1) {
                responseWhenPartOneListed.set(ctx.response());
                partCountWhenPartOneListed.set(ctx.totalParts());
            }
        };
        subscribe(requestWithContext(ctx), new CompletableFuture<>());

        GetObjectResponse firstPartResponse = partResponse(1, TOTAL_PARTS);
        firstPartFuture.complete(firstPartResponse);

        assertThat(responseWhenPartOneListed.get()).isSameAs(firstPartResponse);
        assertThat(partCountWhenPartOneListed.get()).isEqualTo(TOTAL_PARTS);
    }

    /**
     * The size is stored before the part count, so a context with a part count has the size.
     */
    @Test
    void onNext_whenFirstPartCompletes_storesObjectSizeBeforePartCount() {
        stubPartResponses(TOTAL_PARTS);
        HookedResumeContext ctx = new HookedResumeContext();
        AtomicReference<Long> sizeWhenPartCountStored = new AtomicReference<>();
        ctx.beforeSettingPartCount = count -> sizeWhenPartCountStored.set(ctx.bytesToLastCompletedParts());
        subscribe(requestWithContext(ctx), new CompletableFuture<>());

        firstPartFuture.complete(partResponse(1, TOTAL_PARTS));

        assertThat(sizeWhenPartCountStored.get()).isEqualTo(OBJECT_SIZE);
    }

    /**
     * Part 3 completes inside part 2's callback, before part 2 is listed.
     */
    @Test
    void onNext_whenLastTwoPartsCompleteTogether_recordsObjectSizeOnce() {
        Map<Integer, List<CompletableFuture<GetObjectResponse>>> partFutures = stubPendingPartResponses();
        HookedResumeContext ctx = new HookedResumeContext();
        ctx.beforeAddingPart = part -> {
            if (part == 2) {
                partFutures.get(3).get(0).complete(partResponse(3, TOTAL_PARTS));
            }
        };
        CompletableFuture<GetObjectResponse> resultFuture = new CompletableFuture<>();
        subscribe(requestWithContext(ctx), resultFuture);

        partFutures.get(1).get(0).complete(partResponse(1, TOTAL_PARTS));
        partFutures.get(2).get(0).complete(partResponse(2, TOTAL_PARTS));

        assertThat(resultFuture).isCompleted();
        assertThat(ctx.bytesToLastCompletedParts()).isEqualTo(OBJECT_SIZE);
    }

    /**
     * A download resumed with the same context starts while the paused download is listing part 1, so both downloads
     * download part 1 and store the object size.
     */
    @Test
    void onNext_whenResumedWhileFirstPartIsBeingRecorded_recordsObjectSizeOnce() {
        stubPartResponses(TOTAL_PARTS);
        HookedResumeContext ctx = new HookedResumeContext();
        GetObjectRequest request = requestWithContext(ctx);
        CompletableFuture<GetObjectResponse> pausedResult = new CompletableFuture<>();
        CompletableFuture<GetObjectResponse> resumedResult = new CompletableFuture<>();
        AtomicBoolean resumed = new AtomicBoolean();
        ctx.beforeAddingPart = part -> {
            if (part == 1 && resumed.compareAndSet(false, true)) {
                pausedResult.cancel(true);
                subscribe(request, resumedResult);
            }
        };
        subscribe(request, pausedResult);

        firstPartFuture.complete(partResponse(1, TOTAL_PARTS));

        assertThat(resumedResult).isCompleted();
        assertThat(ctx.bytesToLastCompletedParts()).isEqualTo(OBJECT_SIZE);
    }

    /**
     * The paused download lists part 2 after the resumed download read the context. The resumed download's part 3 then
     * completes the context, although its own count says part 3 is not its last part.
     */
    @Test
    void onNext_whenPausedDownloadListsPartAfterResumeStarts_contextListingEveryPartHasObjectSize() {
        Map<Integer, List<CompletableFuture<GetObjectResponse>>> partFutures = stubPendingPartResponses();
        HookedResumeContext ctx = new HookedResumeContext();
        GetObjectRequest request = requestWithContext(ctx);
        CompletableFuture<GetObjectResponse> pausedResult = new CompletableFuture<>();
        AtomicBoolean resumed = new AtomicBoolean();
        ctx.beforeAddingPart = part -> {
            if (part == 2 && resumed.compareAndSet(false, true)) {
                pausedResult.cancel(true);
                subscribe(request, new CompletableFuture<>());
            }
        };
        subscribe(request, pausedResult);

        partFutures.get(1).get(0).complete(partResponse(1, TOTAL_PARTS));
        partFutures.get(2).get(0).complete(partResponse(2, TOTAL_PARTS));
        partFutures.get(3).get(1).complete(partResponse(3, TOTAL_PARTS));

        assertThat(ctx.isComplete()).isTrue();
        assertThat(ctx.bytesToLastCompletedParts()).isEqualTo(OBJECT_SIZE);
    }

    @ParameterizedTest(name = "part count {0}")
    @NullSource
    @ValueSource(ints = 0)
    void onNext_whenResumedContextListsPartOneWithoutPartCount_downloadsPartOneAgain(Integer partCount) {
        stubPartResponses(TOTAL_PARTS);
        MultipartDownloadResumeContext ctx = new MultipartDownloadResumeContext(Arrays.asList(1), 0L);
        if (partCount != null) {
            ctx.totalParts(partCount);
        }
        CompletableFuture<GetObjectResponse> resultFuture = new CompletableFuture<>();
        subscribe(requestWithContext(ctx), resultFuture);

        firstPartFuture.complete(partResponse(1, TOTAL_PARTS));

        assertThat(requestedParts).containsExactlyInAnyOrder(allParts(TOTAL_PARTS));
        assertThat(resultFuture).isCompleted();
    }

    @Test
    void onNext_whenResumedWithOnlyPartOneLeft_completesWithPartOneResponseAndObjectSize() {
        stubPartResponses(TOTAL_PARTS);
        MultipartDownloadResumeContext ctx = new MultipartDownloadResumeContext(Arrays.asList(allParts(TOTAL_PARTS)), 0L);
        CompletableFuture<GetObjectResponse> resultFuture = new CompletableFuture<>();
        subscribe(requestWithContext(ctx), resultFuture);

        GetObjectResponse firstPartResponse = partResponse(1, TOTAL_PARTS);
        firstPartFuture.complete(firstPartResponse);

        assertThat(requestedParts).containsExactly(1);
        assertThat(resultFuture).isCompletedWithValue(firstPartResponse);
        assertThat(ctx.bytesToLastCompletedParts()).isEqualTo(OBJECT_SIZE);
    }

    @Test
    void onSubscribe_whenResumedContextListsEveryPart_completesWithoutRequests() {
        stubPartResponses(TOTAL_PARTS);
        GetObjectResponse firstPartResponse = partResponse(1, TOTAL_PARTS);
        MultipartDownloadResumeContext ctx = new MultipartDownloadResumeContext(Arrays.asList(allParts(TOTAL_PARTS)),
                                                                                OBJECT_SIZE);
        ctx.totalParts(TOTAL_PARTS);
        ctx.response(firstPartResponse);
        CompletableFuture<GetObjectResponse> resultFuture = new CompletableFuture<>();

        subscribe(requestWithContext(ctx), resultFuture);

        assertThat(requestedParts).isEmpty();
        assertThat(resultFuture).isCompletedWithValue(firstPartResponse);
    }

    @Test
    void onNext_whenResultCancelledWhileFirstPartIsRecorded_sendsNoMoreRequests() {
        stubPartResponses(TOTAL_PARTS);
        HookedResumeContext ctx = new HookedResumeContext();
        CompletableFuture<GetObjectResponse> resultFuture = new CompletableFuture<>();
        ctx.beforeAddingPart = part -> resultFuture.cancel(true);
        subscribe(requestWithContext(ctx), resultFuture);

        firstPartFuture.complete(partResponse(1, TOTAL_PARTS));

        assertThat(requestedParts).containsExactly(1);
    }

    /**
     * Part 3 fails inside part 2's callback, which then receives the transformer for part 4.
     */
    @Test
    void onNext_whenPartFailsWhileAnotherPartIsRecorded_sendsNoMoreRequests() {
        int totalParts = 4;
        Map<Integer, List<CompletableFuture<GetObjectResponse>>> partFutures = stubPendingPartResponses();
        HookedResumeContext ctx = new HookedResumeContext();
        ctx.beforeAddingPart = part -> {
            if (part == 2) {
                partFutures.get(3).get(0).completeExceptionally(SdkClientException.create("part 3 failed"));
            }
        };
        subscribe(requestWithContext(ctx), new CompletableFuture<>(), 2);

        partFutures.get(1).get(0).complete(partResponse(1, totalParts));
        partFutures.get(2).get(0).complete(partResponse(2, totalParts));

        assertThat(requestedParts).containsExactly(1, 2, 3);
    }

    private void subscribe(GetObjectRequest request, CompletableFuture<GetObjectResponse> resultFuture) {
        subscribe(request, resultFuture, TOTAL_PARTS);
    }

    private void subscribe(GetObjectRequest request, CompletableFuture<GetObjectResponse> resultFuture,
                           int maxInFlightParts) {
        ParallelMultipartDownloaderSubscriber subscriber =
            new ParallelMultipartDownloaderSubscriber(s3, request, resultFuture, maxInFlightParts);
        subscriber.onSubscribe(new SynchronousTransformerSubscription(subscriber));
    }

    private static GetObjectRequest requestWithContext(MultipartDownloadResumeContext ctx) {
        return GetObjectRequest.builder()
                               .bucket("b")
                               .key("k")
                               .overrideConfiguration(c -> c.putExecutionAttribute(MULTIPART_DOWNLOAD_RESUME_CONTEXT, ctx))
                               .build();
    }

    /**
     * Every part request returns a new future that the test completes, listed by part number in request order.
     */
    private Map<Integer, List<CompletableFuture<GetObjectResponse>>> stubPendingPartResponses() {
        Map<Integer, List<CompletableFuture<GetObjectResponse>>> partFutures = new HashMap<>();
        when(s3.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class))).thenAnswer(invocation -> {
            GetObjectRequest request = invocation.getArgument(0);
            requestedParts.add(request.partNumber());
            CompletableFuture<GetObjectResponse> partFuture = new CompletableFuture<>();
            partFutures.computeIfAbsent(request.partNumber(), part -> new ArrayList<>()).add(partFuture);
            return partFuture;
        });
        return partFutures;
    }

    /**
     * Part 1's request returns {@code firstPartFuture}, which the test completes. Every later part completes immediately.
     */
    private void stubPartResponses(int totalParts) {
        when(s3.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class))).thenAnswer(invocation -> {
            GetObjectRequest request = invocation.getArgument(0);
            int part = request.partNumber();
            requestedParts.add(part);
            if (part == 1) {
                return firstPartFuture;
            }
            return CompletableFuture.completedFuture(partResponse(part, totalParts));
        });
    }

    private static GetObjectResponse partResponse(int part, int totalParts) {
        return GetObjectResponse.builder()
                                .partsCount(totalParts)
                                .eTag(ETAG)
                                .contentLength(10L)
                                .contentRange("bytes " + (part - 1) * 10 + "-" + (part * 10 - 1) + "/" + totalParts * 10)
                                .build();
    }

    private static Integer[] allParts(int totalParts) {
        return IntStream.rangeClosed(1, totalParts).boxed().toArray(Integer[]::new);
    }

    /**
     * Delivers one transformer per unit of demand, synchronously on the requesting thread.
     */
    private static final class SynchronousTransformerSubscription implements Subscription {
        private final ParallelMultipartDownloaderSubscriber subscriber;
        private boolean cancelled;

        SynchronousTransformerSubscription(ParallelMultipartDownloaderSubscriber subscriber) {
            this.subscriber = subscriber;
        }

        @Override
        @SuppressWarnings("unchecked")
        public void request(long n) {
            for (long i = 0; i < n && !cancelled; i++) {
                subscriber.onNext(mock(AsyncResponseTransformer.class));
            }
        }

        @Override
        public void cancel() {
            cancelled = true;
        }
    }

    /**
     * Runs a test hook before the subscriber lists a completed part, and another before it stores the part count.
     */
    private static final class HookedResumeContext extends MultipartDownloadResumeContext {
        private IntConsumer beforeAddingPart = part -> { };
        private IntConsumer beforeSettingPartCount = count -> { };

        @Override
        public void addCompletedPart(int partNumber) {
            beforeAddingPart.accept(partNumber);
            super.addCompletedPart(partNumber);
        }

        @Override
        public void totalParts(int totalParts) {
            beforeSettingPartCount.accept(totalParts);
            super.totalParts(totalParts);
        }
    }
}
