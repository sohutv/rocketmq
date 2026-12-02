/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.rocketmq.broker.longpolling;

import com.alibaba.fastjson2.JSON;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.longpolling.TopicWatchService.TopicWatchFallbackService;
import org.apache.rocketmq.broker.metrics.BrokerMetricsManager;
import org.apache.rocketmq.broker.processor.NotificationProcessor;
import org.apache.rocketmq.broker.processor.PopMessageProcessor;
import org.apache.rocketmq.broker.processor.TopicWatchProcessor;
import org.apache.rocketmq.broker.topic.TopicConfigManager;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.ServiceThread;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.logging.ch.qos.logback.classic.Level;
import org.apache.rocketmq.logging.ch.qos.logback.classic.Logger;
import org.apache.rocketmq.logging.ch.qos.logback.classic.spi.ILoggingEvent;
import org.apache.rocketmq.logging.ch.qos.logback.core.read.ListAppender;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.TopicWatchRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.TopicWatchResponseHeader;
import org.apache.rocketmq.store.DefaultMessageStore;
import org.apache.rocketmq.store.exception.ConsumeQueueException;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class TopicWatchServiceTest {
    private static final String TOPIC = "TEST_TOPIC";
    private BrokerController brokerController;
    private DefaultMessageStore messageStore;
    private TopicConfigManager topicConfigManager;
    private Channel channel;
    private ChannelHandlerContext context;
    private DefaultTopicWatchService defaultService;
    private LmqTopicWatchService lmqService;
    private TopicWatchManager topicWatchManager;
    private TopicWatchProcessor processor;

    @Before
    public void setUp() throws Exception {
        brokerController = mock(BrokerController.class);
        messageStore = mock(DefaultMessageStore.class);
        topicConfigManager = mock(TopicConfigManager.class);
        channel = mock(Channel.class);
        context = mock(ChannelHandlerContext.class);
        when(brokerController.getBrokerConfig()).thenReturn(new BrokerConfig());
        when(brokerController.getMessageStore()).thenReturn(messageStore);
        when(brokerController.getTopicConfigManager()).thenReturn(topicConfigManager);
        when(brokerController.getBrokerMetricsManager()).thenReturn(mock(BrokerMetricsManager.class));
        when(topicConfigManager.selectTopicConfig(TOPIC)).thenReturn(new TopicConfig(TOPIC, 1, 1));
        when(channel.isActive()).thenReturn(true);
        ChannelFuture future = mock(ChannelFuture.class);
        when(channel.writeAndFlush(any())).thenReturn(future);
        when(context.channel()).thenReturn(channel);
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(100L);
        defaultService = new DefaultTopicWatchService(brokerController);
        lmqService = new LmqTopicWatchService(brokerController);
        topicWatchManager = new TopicWatchManager(defaultService, lmqService);
        processor = new TopicWatchProcessor(brokerController, topicWatchManager);
    }

    private RemotingCommand command(long offset) {
        return command(TOPIC, offset);
    }

    private RemotingCommand command(String topic, long offset) {
        TopicWatchRequestHeader header = new TopicWatchRequestHeader();
        header.setTopic(topic);
        header.setTimeoutMillis(30_000L);
        RemotingCommand command = RemotingCommand.createRequestCommand(RequestCode.TOPIC_WATCH, header);
        command.makeCustomHeaderToNet();
        command.setBody(JSON.toJSONBytes(Collections.singletonMap(0, offset)));
        return command;
    }

    private TopicWatchRequest request(long offset) {
        return new TopicWatchRequest(TOPIC, command(offset), channel, 30_000L, System.currentTimeMillis(),
            Collections.singletonMap(0, offset));
    }

    private TopicWatchRequest lmqRequest(String topic, long offset, long timeoutMillis, long suspendTimestamp) {
        return new TopicWatchRequest(topic, command(topic, offset), channel, timeoutMillis, suspendTimestamp,
            Collections.singletonMap(0, offset));
    }

    private Queue<Runnable> pendingEvents() {
        return defaultService.getPendingEvents();
    }

    private int watchRequestCount(String topic) {
        return serviceOf(topic).getWatchRequestTable().containsKey(topic) ? 1 : 0;
    }

    private TopicWatchService serviceOf(String topic) {
        return MixAll.isLmq(topic) ? lmqService : defaultService;
    }

    private boolean suspendWatchRequest(TopicWatchRequest request) {
        return serviceOf(request.getTopic()).suspendWatchRequest(request);
    }

    private void notifyMessageArriving(String topic, int queueId, long maxOffset) {
        serviceOf(topic).notifyMessageArriving(topic, queueId, maxOffset);
    }

    private void checkScheduledRequests() {
        defaultService.handleFallback();
        lmqService.handleFallback();
    }

    private void processPendingEvents() {
        processPendingEvents(defaultService);
        processPendingEvents(lmqService);
    }

    private void processPendingEvents(TopicWatchService service) {
        Runnable event;
        while ((event = service.getPendingEvents().poll()) != null) {
            event.run();
        }
    }

    private RemotingCommand response() {
        ArgumentCaptor<RemotingCommand> captor = ArgumentCaptor.forClass(RemotingCommand.class);
        verify(channel).writeAndFlush(captor.capture());
        return captor.getValue();
    }

    private void awaitEventThreadWaiting(Thread eventThread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (eventThread.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
            Thread.sleep(1L);
        }
        assertThat(eventThread.getState()).isEqualTo(Thread.State.WAITING);
    }

    @Test
    public void testDuplicateKeepsOldRequestAndSnapshot() throws Exception {
        RemotingCommand oldRequest = command(100L);
        assertThat(processor.processRequest(context, oldRequest)).isNull();
        RemotingCommand duplicate = command(200L);
        RemotingCommand rejected = processor.processRequest(context, duplicate);
        assertThat(rejected.getCode()).isEqualTo(ResponseCode.POLLING_FULL);
        assertThat(rejected.getOpaque()).isEqualTo(duplicate.getOpaque());
        assertThat(duplicate.isSuspended()).isFalse();
        assertThat(watchRequestCount(TOPIC)).isEqualTo(1);
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(101L);
        notifyMessageArriving(TOPIC, 0, 101L);
        verifyNoInteractions(messageStore);
        processPendingEvents();
        RemotingCommand response = response();
        assertThat(response.getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(response.getOpaque()).isEqualTo(oldRequest.getOpaque());
        assertThat(((TopicWatchResponseHeader) response.readCustomHeader()).getOffset()).isEqualTo(101L);
        assertThat(watchRequestCount(TOPIC)).isZero();
    }

    @Test
    public void testMessageBeforeRegistrationIsFoundByInitialCheck() throws Exception {
        notifyMessageArriving(TOPIC, 0, 100L);
        RemotingCommand request = command(99L);
        assertThat(processor.processRequest(context, request)).isNull();
        assertThat(request.isSuspended()).isTrue();
        verifyNoInteractions(messageStore);
        verify(channel, never()).writeAndFlush(any());
        processPendingEvents();
        assertThat(response().getOpaque()).isEqualTo(request.getOpaque());
        assertThat(watchRequestCount(TOPIC)).isZero();
    }

    @Test
    public void testMessageDuringOffsetCheckNotifiesWithoutAnotherLookup() throws Exception {
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenAnswer(invocation -> {
            notifyMessageArriving(TOPIC, 0, 101L);
            return 100L;
        });
        RemotingCommand request = command(100L);
        assertThat(processor.processRequest(context, request)).isNull();
        processPendingEvents();
        verify(messageStore).getMaxOffsetInQueue(TOPIC, 0);
        assertThat(response().getOpaque()).isEqualTo(request.getOpaque());
        assertThat(watchRequestCount(TOPIC)).isZero();
    }

    @Test
    public void testConcurrentNotificationsAreCoalescedAndCanBeEnqueuedAgain() throws Exception {
        processor.processRequest(context, command(100L));
        processPendingEvents();
        clearInvocations(messageStore);
        ExecutorService producers = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<?> first = producers.submit(() -> {
                start.await();
                for (int i = 0; i < 1000; i++) {
                    notifyMessageArriving(TOPIC, 0, 101L);
                }
                return null;
            });
            Future<?> second = producers.submit(() -> {
                start.await();
                for (int i = 0; i < 1000; i++) {
                    notifyMessageArriving(TOPIC, 0, 102L);
                }
                return null;
            });
            start.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
        } finally {
            producers.shutdownNow();
        }
        verifyNoInteractions(messageStore);
        verify(channel, never()).writeAndFlush(any());
        assertThat(pendingEvents()).hasSize(1);
        processPendingEvents();
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        verifyNoInteractions(messageStore);
        assertThat(watchRequestCount(TOPIC)).isZero();

        clearInvocations(channel);
        suspendWatchRequest(request(100L));
        processPendingEvents();
        clearInvocations(messageStore);
        notifyMessageArriving(TOPIC, 0, 101L);
        assertThat(pendingEvents()).hasSize(1);
        processPendingEvents();
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        verifyNoInteractions(messageStore);
    }

    @Test
    public void testNotificationUsesMatchingQueueOffsetWithoutStoreLookup() throws Exception {
        when(topicConfigManager.selectTopicConfig(TOPIC)).thenReturn(new TopicConfig(TOPIC, 2, 2));
        when(messageStore.getMaxOffsetInQueue(TOPIC, 1)).thenReturn(100L);
        Map<Integer, Long> snapshot = new HashMap<>();
        snapshot.put(0, 100L);
        snapshot.put(1, 100L);
        TopicWatchRequest request = new TopicWatchRequest(TOPIC, command(100L), channel, 30_000L,
            System.currentTimeMillis(), snapshot);
        suspendWatchRequest(request);
        processPendingEvents();
        clearInvocations(messageStore);
        // 不匹配的事件不能阻止后续其他队列的有效通知。
        notifyMessageArriving(TOPIC, 0, 100L);
        assertThat(pendingEvents()).isEmpty();
        notifyMessageArriving(TOPIC, 1, 101L);
        notifyMessageArriving(TOPIC, 0, 102L);
        assertThat(pendingEvents()).hasSize(1);
        verify(channel, never()).writeAndFlush(any());
        processPendingEvents();
        TopicWatchResponseHeader header = (TopicWatchResponseHeader) response().readCustomHeader();
        assertThat(header.getQueueId()).isEqualTo(1);
        assertThat(header.getOffset()).isEqualTo(101L);
        verifyNoInteractions(messageStore);
    }

    @Test
    public void testNotificationsWithoutWatchDoNotReadStore() {
        notifyMessageArriving(TOPIC, 0, 101L);
        processPendingEvents();
        verifyNoInteractions(messageStore);
        verify(channel, never()).writeAndFlush(any());
    }

    @Test
    public void testLmqMessageNotificationDoesNotQueryStoreOrEnterNormalScan() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "WATCH";
        TopicWatchRequest request = lmqRequest(topic, 100L, 30_000L, System.currentTimeMillis());
        assertThat(suspendWatchRequest(request)).isTrue();
        processPendingEvents();
        clearInvocations(messageStore);

        notifyMessageArriving(topic, MixAll.LMQ_QUEUE_ID, 101L);
        processPendingEvents();

        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        verifyNoInteractions(messageStore);
        assertThat(defaultService.getWatchRequestTable()).isEmpty();
    }

    @Test
    public void testDuplicateLmqWatchKeepsTheOriginalRegistration() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "DUPLICATE";
        TopicWatchRequest original = lmqRequest(topic, 100L, 30_000L, System.currentTimeMillis());
        TopicWatchRequest duplicate = lmqRequest(topic, 200L, 30_000L, System.currentTimeMillis());
        assertThat(suspendWatchRequest(original)).isTrue();
        assertThat(suspendWatchRequest(duplicate)).isFalse();
        assertThat(duplicate.getRequestCommand().isSuspended()).isFalse();

        processPendingEvents();
        notifyMessageArriving(topic, MixAll.LMQ_QUEUE_ID, 101L);
        processPendingEvents();

        RemotingCommand response = response();
        assertThat(response.getOpaque()).isEqualTo(original.getRequestCommand().getOpaque());
        assertThat(watchRequestCount(topic)).isZero();
    }

    @Test
    public void testLmqTimeoutIsHandledByDeadlineIndex() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "TIMEOUT";
        TopicWatchRequest request = lmqRequest(topic, 100L, 1L, System.currentTimeMillis() - 1000L);
        assertThat(suspendWatchRequest(request)).isTrue();
        assertThat(lmqService.getPendingTimeoutRequests()).hasSize(1);

        clearInvocations(messageStore);
        checkScheduledRequests();

        assertThat(response().getCode()).isEqualTo(ResponseCode.PULL_NOT_FOUND);
        verifyNoInteractions(messageStore);
        assertThat(watchRequestCount(topic)).isZero();
    }

    @Test
    public void testLmqTimeoutIndexProcessesLaterShortDeadlineFirst() {
        long now = System.currentTimeMillis();
        String longTopic = MixAll.LMQ_PREFIX + "LONG_DEADLINE";
        String shortTopic = MixAll.LMQ_PREFIX + "SHORT_DEADLINE";
        TopicWatchRequest longRequest = lmqRequest(longTopic, 100L, 60_000L, now);
        TopicWatchRequest shortRequest = lmqRequest(shortTopic, 100L, 1L, now - 1000L);

        assertThat(suspendWatchRequest(longRequest)).isTrue();
        assertThat(suspendWatchRequest(shortRequest)).isTrue();
        assertThat(lmqService.getPendingTimeoutRequests().first()).isSameAs(shortRequest);

        lmqService.handleFallback();

        ArgumentCaptor<RemotingCommand> captor = ArgumentCaptor.forClass(RemotingCommand.class);
        verify(channel).writeAndFlush(captor.capture());
        assertThat(captor.getValue().getOpaque()).isEqualTo(shortRequest.getRequestCommand().getOpaque());
        assertThat(watchRequestCount(shortTopic)).isZero();
        assertThat(watchRequestCount(longTopic)).isEqualTo(1);
        assertThat(lmqService.getPendingTimeoutRequests()).containsExactly(longRequest);
    }

    @Test
    public void testLmqShortDeadlineWakesFallbackWaitingForLongDeadline() throws Exception {
        long now = System.currentTimeMillis();
        String longTopic = MixAll.LMQ_PREFIX + "WAIT_LONG_DEADLINE";
        String shortTopic = MixAll.LMQ_PREFIX + "WAIT_SHORT_DEADLINE";
        TopicWatchRequest longRequest = lmqRequest(longTopic, 100L, 60_000L, now);
        TopicWatchRequest shortRequest = lmqRequest(shortTopic, 100L, 1L, now - 1000L);
        CountDownLatch written = new CountDownLatch(1);
        doAnswer(invocation -> {
            written.countDown();
            return mock(ChannelFuture.class);
        }).when(channel).writeAndFlush(any());

        assertThat(suspendWatchRequest(longRequest)).isTrue();
        ServiceThread fallbackService = lmqService.getTopicWatchFallbackService();
        fallbackService.start();
        try {
            assertThat(suspendWatchRequest(shortRequest)).isTrue();
            assertThat(written.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(watchRequestCount(shortTopic)).isZero();
            assertThat(watchRequestCount(longTopic)).isEqualTo(1);
            assertThat(lmqService.getPendingTimeoutRequests()).containsExactly(longRequest);
        } finally {
            lmqService.shutdown();
        }
    }

    @Test
    public void testStaleLmqTimeoutCannotRemoveReplacementWatch() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "REPLACED";
        TopicWatchRequest oldRequest = lmqRequest(topic, 100L, 1L, System.currentTimeMillis() - 1000L);
        assertThat(suspendWatchRequest(oldRequest)).isTrue();
        processPendingEvents();
        notifyMessageArriving(topic, MixAll.LMQ_QUEUE_ID, 101L);
        processPendingEvents();
        clearInvocations(channel);

        TopicWatchRequest replacement = lmqRequest(topic, 200L, 60_000L, System.currentTimeMillis());
        assertThat(suspendWatchRequest(replacement)).isTrue();
        processPendingEvents();
        checkScheduledRequests();

        verify(channel, never()).writeAndFlush(any());
        assertThat(watchRequestCount(topic)).isEqualTo(1);
    }

    @Test
    public void testManyLmqWatchesDoNotAddPeriodicOffsetQueries() throws Exception {
        final int lmqCount = 10_000;
        for (int i = 0; i < lmqCount; i++) {
            String topic = MixAll.LMQ_PREFIX + "BULK_" + i;
            assertThat(suspendWatchRequest(lmqRequest(topic, 100L, 60_000L, System.currentTimeMillis()))).isTrue();
        }
        processPendingEvents();
        clearInvocations(messageStore);

        checkScheduledRequests();

        verifyNoInteractions(messageStore);
        assertThat(defaultService.getWatchRequestTable()).isEmpty();
        assertThat(watchRequestCount(MixAll.LMQ_PREFIX + "BULK_9999")).isEqualTo(1);
    }

    @Test
    public void testNormalTopicScanIsIndependentFromLmqWatches() throws Exception {
        String lmqTopic = MixAll.LMQ_PREFIX + "ISOLATED";
        assertThat(suspendWatchRequest(lmqRequest(lmqTopic, 100L, 60_000L, System.currentTimeMillis()))).isTrue();
        assertThat(suspendWatchRequest(request(100L))).isTrue();
        processPendingEvents();
        clearInvocations(messageStore);
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(101L);

        checkScheduledRequests();

        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        verify(messageStore).getMaxOffsetInQueue(TOPIC, 0);
        verify(messageStore, never()).getMaxOffsetInQueue(lmqTopic, 0);
        assertThat(watchRequestCount(lmqTopic)).isEqualTo(1);
    }

    @Test
    public void testFailedInitialCheckDoesNotPreventFallbackScan() throws Exception {
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0))
            .thenThrow(new ConsumeQueueException("test")).thenReturn(101L);
        suspendWatchRequest(request(100L));
        processPendingEvents();
        assertThat(watchRequestCount(TOPIC)).isEqualTo(1);
        verify(channel, never()).writeAndFlush(any());

        defaultService.handleFallback();
        verify(messageStore, times(2)).getMaxOffsetInQueue(TOPIC, 0);
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
    }

    @Test
    public void testExpiredRequestAllowsNewWatchAfterScan() {
        TopicWatchRequest oldRequest = new TopicWatchRequest(TOPIC, command(100L), channel, 1L,
            System.currentTimeMillis() - 1000, Collections.singletonMap(0, 100L));
        assertThat(suspendWatchRequest(oldRequest)).isTrue();
        TopicWatchRequest next = request(100L);
        assertThat(suspendWatchRequest(next)).isFalse();
        assertThat(next.getRequestCommand().isSuspended()).isFalse();
        verify(channel, never()).writeAndFlush(any());
        checkScheduledRequests();
        assertThat(suspendWatchRequest(next)).isTrue();
        assertThat(response().getCode()).isEqualTo(ResponseCode.PULL_NOT_FOUND);
        assertThat(watchRequestCount(TOPIC)).isEqualTo(1);
    }

    @Test
    public void testDisconnectedRequestAllowsNewWatchAfterScan() throws Exception {
        Channel disconnected = mock(Channel.class);
        TopicWatchRequest oldRequest = new TopicWatchRequest(TOPIC, command(100L), disconnected, 30_000L,
            System.currentTimeMillis(), Collections.singletonMap(0, 100L));
        assertThat(suspendWatchRequest(oldRequest)).isTrue();
        TopicWatchRequest next = request(100L);
        assertThat(suspendWatchRequest(next)).isFalse();
        assertThat(next.getRequestCommand().isSuspended()).isFalse();
        checkScheduledRequests();
        assertThat(suspendWatchRequest(next)).isTrue();
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(101L);
        notifyMessageArriving(TOPIC, 0, 101L);
        processPendingEvents();
        assertThat(response().getOpaque()).isEqualTo(next.getRequestCommand().getOpaque());
        verify(disconnected, never()).writeAndFlush(any());
    }

    @Test
    public void testTimeoutStillWorksWhenTopicIsDeleted() {
        when(topicConfigManager.selectTopicConfig(TOPIC)).thenReturn(null);
        TopicWatchRequest expired = new TopicWatchRequest(TOPIC, command(100L), channel, 1L,
            System.currentTimeMillis() - 1000, Collections.singletonMap(0, 100L));
        suspendWatchRequest(expired);
        checkScheduledRequests();
        assertThat(response().getCode()).isEqualTo(ResponseCode.PULL_NOT_FOUND);
        assertThat(watchRequestCount(TOPIC)).isZero();
    }

    @Test
    public void testStaleNotificationDoesNotCompleteNextWatch() throws Exception {
        TopicWatchRequest previous = request(100L);
        TopicWatchRequest next = request(200L);
        suspendWatchRequest(previous);
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenAnswer(invocation -> {
            notifyMessageArriving(TOPIC, 0, 101L);
            return 101L;
        }).thenReturn(200L);
        doAnswer(invocation -> {
            // 旧请求已删除，发送响应时允许同 topic 的新请求注册。
            assertThat(suspendWatchRequest(next)).isTrue();
            return mock(ChannelFuture.class);
        }).when(channel).writeAndFlush(any());
        processPendingEvents();
        assertThat(response().getOpaque()).isEqualTo(previous.getRequestCommand().getOpaque());
        assertThat(watchRequestCount(TOPIC)).isEqualTo(1);
        verify(messageStore, times(2)).getMaxOffsetInQueue(TOPIC, 0);
    }

    @Test
    public void testPendingOldNotificationDoesNotSuppressNextWatchNotification() throws Exception {
        TopicWatchRequest previous = request(100L);
        suspendWatchRequest(previous);
        processPendingEvents();
        notifyMessageArriving(TOPIC, 0, 101L);
        // 消息通知尚未出队时，扫描先完成旧请求。
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(101L);
        checkScheduledRequests();
        assertThat(response().getOpaque()).isEqualTo(previous.getRequestCommand().getOpaque());
        clearInvocations(channel);

        TopicWatchRequest next = request(200L);
        assertThat(suspendWatchRequest(next)).isTrue();
        notifyMessageArriving(TOPIC, 0, 201L);
        assertThat(pendingEvents()).hasSize(3);
        processPendingEvents();
        RemotingCommand response = response();
        assertThat(response.getOpaque()).isEqualTo(next.getRequestCommand().getOpaque());
        assertThat(((TopicWatchResponseHeader) response.readCustomHeader()).getOffset()).isEqualTo(201L);
        assertThat(watchRequestCount(TOPIC)).isZero();
    }

    @Test
    public void testFallbackFindsMessageWithoutEventAndQueuedCheckDoesNotRespondAgain() throws Exception {
        suspendWatchRequest(request(100L));
        processPendingEvents();
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(101L);
        checkScheduledRequests();
        notifyMessageArriving(TOPIC, 0, 101L);
        processPendingEvents();
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(watchRequestCount(TOPIC)).isZero();
    }

    @Test
    public void testPeriodicScanRunsWhileEventThreadIsBlocked() throws Exception {
        CountDownLatch eventChecking = new CountDownLatch(1);
        CountDownLatch releaseEvent = new CountDownLatch(1);
        CountDownLatch scanned = new CountDownLatch(1);
        AtomicReference<Thread> eventThread = new AtomicReference<>();
        AtomicReference<Thread> scanThread = new AtomicReference<>();
        brokerController.getBrokerConfig().setShortPollingTimeMills(10L);
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenAnswer(invocation -> {
            if (Thread.currentThread().getName().equals(defaultService.getServiceName())) {
                eventThread.set(Thread.currentThread());
                eventChecking.countDown();
                releaseEvent.await(5, TimeUnit.SECONDS);
            } else {
                scanThread.set(Thread.currentThread());
                if (eventChecking.getCount() == 0) {
                    scanned.countDown();
                }
            }
            return 101L;
        });
        // 先让扫描保持请求挂起，确保通知线程能够进入检查。
        suspendWatchRequest(request(101L));
        defaultService.start();
        try {
            assertThat(eventChecking.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(scanned.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(scanThread.get()).isNotSameAs(eventThread.get());
            assertThat(scanThread.get().getName()).isEqualTo(defaultService.getServiceName() + "FallbackService");
            assertThat(eventThread.get().getName()).isEqualTo(defaultService.getServiceName());
            assertThat(watchRequestCount(TOPIC)).isEqualTo(1);
        } finally {
            releaseEvent.countDown();
            defaultService.shutdown();
            lmqService.shutdown();
        }
        assertThat(eventThread.get().isAlive()).isFalse();
        assertThat(scanThread.get().isAlive()).isFalse();
    }

    @Test
    public void testEventAndScanRespondOnlyOnceWhenCheckingConcurrently() throws Exception {
        suspendWatchRequest(request(100L));
        processPendingEvents();
        CountDownLatch checking = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenAnswer(invocation -> {
            checking.countDown();
            release.await(5, TimeUnit.SECONDS);
            return 101L;
        });
        ExecutorService scanner = Executors.newSingleThreadExecutor();
        try {
            Future<?> scan = scanner.submit(() -> checkScheduledRequests());
            assertThat(checking.await(5, TimeUnit.SECONDS)).isTrue();
            notifyMessageArriving(TOPIC, 0, 101L);
            processPendingEvents();
            assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
            release.countDown();
            scan.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            scanner.shutdownNow();
        }
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(watchRequestCount(TOPIC)).isZero();
    }

    @Test
    public void testMasterOnlineWakesPendingRequest() {
        suspendWatchRequest(request(100L));
        defaultService.notifyMasterOnline();
        defaultService.notifyMasterOnline();
        verify(channel, never()).writeAndFlush(any());
        processPendingEvents();
        RemotingCommand response = response();
        assertThat(response.getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(((TopicWatchResponseHeader) response.readCustomHeader()).getQueueId()).isEqualTo(-1);
        assertThat(watchRequestCount(TOPIC)).isZero();
    }

    @Test
    public void testServiceThreadHandlesRegistrationMessageAndShutdown() throws Exception {
        CountDownLatch written = new CountDownLatch(1);
        CountDownLatch initialCheck = new CountDownLatch(1);
        AtomicLong maxOffset = new AtomicLong(100L);
        AtomicReference<Thread> checkingThread = new AtomicReference<>();
        AtomicReference<Thread> writingThread = new AtomicReference<>();
        brokerController.getBrokerConfig().setShortPollingTimeMills(60_000L);
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenAnswer(invocation -> {
            checkingThread.set(Thread.currentThread());
            long offset = maxOffset.get();
            initialCheck.countDown();
            return offset;
        });
        doAnswer(invocation -> {
            writingThread.set(Thread.currentThread());
            written.countDown();
            return mock(ChannelFuture.class);
        }).when(channel).writeAndFlush(any());
        defaultService.start();
        try {
            suspendWatchRequest(request(100L));
            assertThat(initialCheck.await(5, TimeUnit.SECONDS)).isTrue();
            awaitEventThreadWaiting(checkingThread.get());
            verify(channel, never()).writeAndFlush(any());
            maxOffset.set(101L);
            notifyMessageArriving(TOPIC, 0, 101L);
            assertThat(written.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(checkingThread.get()).isSameAs(writingThread.get());
            assertThat(writingThread.get()).isNotSameAs(Thread.currentThread());
            assertThat(writingThread.get().getName()).isEqualTo(defaultService.getServiceName());
            verify(brokerController, never()).getTopicWatchExecutor();
            awaitEventThreadWaiting(writingThread.get());
        } finally {
            defaultService.shutdown();
            lmqService.shutdown();
        }
        assertThat(writingThread.get().isAlive()).isFalse();
        verify(messageStore).getMaxOffsetInQueue(TOPIC, 0);
    }

    @Test
    public void testShutdownInterruptsIdleLmqTimeoutThread() throws Exception {
        assertLmqThreadStopsOnShutdown();
    }

    @Test
    public void testShutdownInterruptsLmqThreadWithFutureDeadline() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "SHUTDOWN";
        suspendWatchRequest(lmqRequest(topic, 100L, 60_000L, System.currentTimeMillis()));
        processPendingEvents();
        assertLmqThreadStopsOnShutdown();
        verify(channel, never()).writeAndFlush(any());
    }

    private void assertLmqThreadStopsOnShutdown() throws Exception {
        Field threadField = ServiceThread.class.getDeclaredField("thread");
        threadField.setAccessible(true);
        defaultService.start();
        lmqService.start();
        Thread lmqThread = (Thread) threadField.get(lmqService.getTopicWatchFallbackService());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            assertThat(lmqThread.getName()).isEqualTo(lmqService.getServiceName() + "FallbackService");
            executor.submit(() -> lmqService.shutdown()).get(5, TimeUnit.SECONDS);
            assertThat(lmqThread.isAlive()).isFalse();
        } finally {
            lmqThread.interrupt();
            executor.shutdownNow();
            defaultService.shutdown();
            lmqService.shutdown();
            lmqThread.join(5000L);
        }
    }

    @Test
    public void testRegistrationAndCompletionKeepDefaultTableConsistent() throws Exception {
        assertRegistrationAndCompletionAreAtomic(false);
    }

    @Test
    public void testLmqTimeoutBeforeRegistrationPublicationIsNotLost() throws Exception {
        assertRegistrationAndCompletionAreAtomic(true);
    }

    private void assertRegistrationAndCompletionAreAtomic(boolean lmq) throws Exception {
        String topic = lmq ? MixAll.LMQ_PREFIX + "REGISTER_RACE" : TOPIC;
        TopicWatchRequest original = lmqRequest(topic, 100L, 1L, System.currentTimeMillis() - 1000L);
        TopicWatchRequest replacement = lmqRequest(topic, 200L, 60_000L, System.currentTimeMillis());
        CountDownLatch indexed = new CountDownLatch(1);
        CountDownLatch publish = new CountDownLatch(1);
        CountDownLatch completing = new CountDownLatch(1);
        AtomicReference<Thread> completingThread = new AtomicReference<>();
        // 在注册回调返回、主表尚未发布时暂停，确定性地制造注册与完成交错。
        ConcurrentHashMap<String, TopicWatchRequest> table = new ConcurrentHashMap<String, TopicWatchRequest>() {
            @Override
            public TopicWatchRequest compute(String key,
                BiFunction<? super String, ? super TopicWatchRequest, ? extends TopicWatchRequest> function) {
                return super.compute(key, (topicKey, current) -> {
                    TopicWatchRequest result = function.apply(topicKey, current);
                    if (result == original && current == null) {
                        indexed.countDown();
                        try {
                            assertThat(publish.await(5, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                    return result;
                });
            }
        };
        TopicWatchService service = serviceOf(topic);
        Field tableField = TopicWatchService.class.getDeclaredField("watchRequestTable");
        tableField.setAccessible(true);
        tableField.set(service, table);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> registration = executor.submit(() -> suspendWatchRequest(original));
            assertThat(indexed.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(table).doesNotContainKey(topic);
            if (lmq) {
                // 到期消费者已能取得请求，但主表尚未发布，完成操作必须等待注册事务结束。
                assertThat(lmqService.getPendingTimeoutRequests().first()).isSameAs(original);
            }
            Future<Boolean> replacementRegistration = executor.submit(() -> {
                completingThread.set(Thread.currentThread());
                completing.countDown();
                service.notify(original, -1, -1L, true);
                return suspendWatchRequest(replacement);
            });
            assertThat(completing.await(5, TimeUnit.SECONDS)).isTrue();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (completingThread.get().getState() != Thread.State.BLOCKED
                && !replacementRegistration.isDone() && System.nanoTime() < deadline) {
                Thread.sleep(1L);
            }
            assertThat(completingThread.get().getState()).isEqualTo(Thread.State.BLOCKED);
            publish.countDown();
            assertThat(registration.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(replacementRegistration.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(table.get(topic)).isSameAs(replacement);
            if (lmq) {
                assertThat(lmqService.getPendingTimeoutRequests()).containsExactly(replacement);
            }
            processPendingEvents();
            assertThat(response().getOpaque()).isEqualTo(original.getRequestCommand().getOpaque());
            assertThat(response().getCode()).isEqualTo(ResponseCode.PULL_NOT_FOUND);
            assertThat(table.get(topic)).isSameAs(replacement);
        } finally {
            publish.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testSlowLmqTimeoutDoesNotBlockDefaultScan() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "SLOW_TIMEOUT";
        TopicWatchRequest expired = lmqRequest(topic, 100L, 1L, System.currentTimeMillis() - 1000L);
        CountDownLatch timeoutWriting = new CountDownLatch(1);
        CountDownLatch releaseTimeout = new CountDownLatch(1);
        CountDownLatch normalWritten = new CountDownLatch(1);
        AtomicReference<Thread> timeoutThread = new AtomicReference<>();
        AtomicReference<Thread> scanThread = new AtomicReference<>();
        doAnswer(invocation -> {
            RemotingCommand result = invocation.getArgument(0);
            if (result.getOpaque() == expired.getRequestCommand().getOpaque()) {
                timeoutThread.set(Thread.currentThread());
                timeoutWriting.countDown();
                assertThat(releaseTimeout.await(5, TimeUnit.SECONDS)).isTrue();
            } else {
                scanThread.set(Thread.currentThread());
                normalWritten.countDown();
            }
            return mock(ChannelFuture.class);
        }).when(channel).writeAndFlush(any());
        suspendWatchRequest(expired);
        lmqService.getTopicWatchFallbackService().start();
        try {
            assertThat(timeoutWriting.await(5, TimeUnit.SECONDS)).isTrue();
            suspendWatchRequest(request(100L));
            processPendingEvents();
            when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(101L);
            brokerController.getBrokerConfig().setShortPollingTimeMills(10L);
            defaultService.start();
            assertThat(normalWritten.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(timeoutThread.get().getName()).isEqualTo(lmqService.getServiceName() + "FallbackService");
            assertThat(scanThread.get().getName()).isEqualTo(defaultService.getServiceName() + "FallbackService");
            assertThat(watchRequestCount(TOPIC)).isZero();
        } finally {
            releaseTimeout.countDown();
            defaultService.shutdown();
            lmqService.shutdown();
        }
        assertThat(timeoutThread.get().isAlive()).isFalse();
    }

    @Test
    public void testLmqNotificationUsesArrivingQueue() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "QUEUE_FILTER";
        when(messageStore.getMaxOffsetInQueue(topic, 0)).thenReturn(100L);
        TopicWatchRequest request = lmqRequest(topic, 100L, 60_000L, System.currentTimeMillis());
        suspendWatchRequest(request);
        processPendingEvents();
        clearInvocations(messageStore);
        notifyMessageArriving(topic, 1, 101L);
        assertThat(lmqService.getPendingEvents()).hasSize(1);
        verifyNoInteractions(messageStore);
        processPendingEvents();
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        TopicWatchResponseHeader header = (TopicWatchResponseHeader) response().readCustomHeader();
        assertThat(header.getQueueId()).isEqualTo(1);
        assertThat(header.getOffset()).isEqualTo(101L);
        verifyNoInteractions(messageStore);
    }

    @Test
    public void testOffsetLookupFailureLeavesWatchAvailableForEvent() throws Exception {
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenThrow(new ConsumeQueueException("test"));
        processor.processRequest(context, command(100L));
        processPendingEvents();
        assertThat(watchRequestCount(TOPIC)).isEqualTo(1);
        clearInvocations(messageStore);
        notifyMessageArriving(TOPIC, 0, 101L);
        processPendingEvents();
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        verifyNoInteractions(messageStore);
    }

    @Test
    public void testHundredThousandLmqWatchesAreExcludedFromDefaultScan() throws Exception {
        long now = System.currentTimeMillis();
        for (int i = 0; i < 100_000; i++) {
            String topic = MixAll.LMQ_PREFIX + "LARGE_" + i;
            assertThat(suspendWatchRequest(lmqRequest(topic, 100L, 600_000L, now))).isTrue();
        }
        assertThat(lmqService.getWatchRequestTable()).hasSize(100_000);
        // 截止时间相同也不能合并请求；普通扫描只应访问自身请求表。
        assertThat(lmqService.getPendingTimeoutRequests()).hasSize(100_000);
        assertThat(lmqService.getFallbackIndexSize()).isEqualTo(100_000L);
        assertThat(suspendWatchRequest(request(100L))).isTrue();
        processPendingEvents(defaultService);
        clearInvocations(messageStore);
        when(messageStore.getMaxOffsetInQueue(TOPIC, 0)).thenReturn(101L);

        defaultService.handleFallback();
        lmqService.handleFallback();

        verify(messageStore).getMaxOffsetInQueue(TOPIC, 0);
        assertThat(org.mockito.Mockito.mockingDetails(messageStore).getInvocations()).hasSize(1);
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(defaultService.getWatchRequestTable()).isEmpty();
        assertThat(lmqService.getPendingTimeoutRequests()).hasSize(100_000);
        assertThat(lmqService.getFallbackIndexSize()).isEqualTo(100_000L);
    }

    @Test
    public void testRepeatedLmqCompletionDoesNotRetainHistoricalTimeouts() {
        String topic = MixAll.LMQ_PREFIX + "CHURN";
        long now = System.currentTimeMillis();
        for (int i = 0; i < 10_000; i++) {
            assertThat(suspendWatchRequest(lmqRequest(topic, 100L, 600_000L, now))).isTrue();
            notifyMessageArriving(topic, 0, 101L);
            processPendingEvents(lmqService);
            assertThat(lmqService.getWatchRequestTable()).isEmpty();
            assertThat(lmqService.getPendingTimeoutRequests()).isEmpty();
            assertThat(lmqService.getFallbackIndexSize()).isZero();
        }
        verify(channel, times(10_000)).writeAndFlush(any());
    }

    @Test
    public void testProcessorRoutesDefaultAndLmqRequestsIndependently() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "PROCESSOR";
        when(topicConfigManager.selectTopicConfig(topic)).thenReturn(new TopicConfig(topic, 1, 1));
        RemotingCommand normal = command(100L);
        RemotingCommand lmq = command(topic, 100L);
        assertThat(processor.processRequest(context, normal)).isNull();
        assertThat(processor.processRequest(context, lmq)).isNull();
        assertThat(processor.processRequest(context, command(topic, 200L)).getCode())
            .isEqualTo(ResponseCode.POLLING_FULL);
        assertThat(defaultService.getWatchRequestTable()).containsOnlyKeys(TOPIC);
        assertThat(defaultService.getFallbackIndexSize()).isZero();
        assertThat(lmqService.getWatchRequestTable()).containsOnlyKeys(topic);
        assertThat(lmqService.getPendingTimeoutRequests()).hasSize(1);
        assertThat(lmqService.getWatchRequestTable().get(topic).getRequestCommand()).isSameAs(lmq);
    }

    @Test
    public void testMessageListenerRoutesNotificationsWithoutReadingStore() {
        String topic = MixAll.LMQ_PREFIX + "LISTENER";
        suspendWatchRequest(request(100L));
        suspendWatchRequest(lmqRequest(topic, 100L, 60_000L, System.currentTimeMillis()));
        processPendingEvents();
        clearInvocations(messageStore);
        NotifyMessageArrivingListener listener = new NotifyMessageArrivingListener(mock(PullRequestHoldService.class),
            mock(PopMessageProcessor.class), mock(NotificationProcessor.class), topicWatchManager);

        listener.arriving(topic, 0, 101L, 0L, 0L, null, null);
        assertThat(defaultService.getPendingEvents()).isEmpty();
        assertThat(lmqService.getPendingEvents()).hasSize(1);
        listener.arriving(TOPIC, 0, 101L, 0L, 0L, null, null);
        assertThat(defaultService.getPendingEvents()).hasSize(1);
        processPendingEvents();

        verifyNoInteractions(messageStore);
        verify(channel, times(2)).writeAndFlush(any());
        assertThat(defaultService.getWatchRequestTable()).isEmpty();
        assertThat(lmqService.getWatchRequestTable()).isEmpty();
        assertThat(lmqService.getPendingTimeoutRequests()).isEmpty();
        assertThat(lmqService.getFallbackIndexSize()).isZero();
    }

    @Test
    public void testLmqInitialCompletionAndDisconnectRemoveTimeoutIndex() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "INITIAL_CLEANUP";
        when(messageStore.getMaxOffsetInQueue(topic, 0)).thenReturn(101L);
        suspendWatchRequest(lmqRequest(topic, 100L, 60_000L, System.currentTimeMillis()));
        processPendingEvents();
        assertThat(response().getCode()).isEqualTo(ResponseCode.SUCCESS);
        assertThat(lmqService.getPendingTimeoutRequests()).isEmpty();
        assertThat(lmqService.getFallbackIndexSize()).isZero();

        when(channel.isActive()).thenReturn(false);
        suspendWatchRequest(lmqRequest(topic, 200L, 60_000L, System.currentTimeMillis()));
        processPendingEvents();
        assertThat(lmqService.getWatchRequestTable()).isEmpty();
        assertThat(lmqService.getPendingTimeoutRequests()).isEmpty();
        assertThat(lmqService.getFallbackIndexSize()).isZero();
        verify(channel).writeAndFlush(any());
    }

    @Test
    public void testMasterOnlineCleansBothServicesAndLmqTimeoutIndex() {
        suspendWatchRequest(request(100L));
        suspendWatchRequest(lmqRequest(MixAll.LMQ_PREFIX + "MASTER", 100L, 60_000L, System.currentTimeMillis()));
        defaultService.notifyMasterOnline();
        lmqService.notifyMasterOnline();
        lmqService.notifyMasterOnline();
        processPendingEvents();
        verify(channel, times(2)).writeAndFlush(any());
        assertThat(defaultService.getWatchRequestTable()).isEmpty();
        assertThat(lmqService.getWatchRequestTable()).isEmpty();
        assertThat(lmqService.getPendingTimeoutRequests()).isEmpty();
        assertThat(lmqService.getFallbackIndexSize()).isZero();
    }

    @Test
    public void testLmqTimeoutAndNotificationRaceRespondsOnce() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "COMPLETION_RACE";
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 100; i++) {
                TopicWatchRequest request = lmqRequest(topic, 100L, 1L, System.currentTimeMillis() - 1000L);
                assertThat(suspendWatchRequest(request)).isTrue();
                notifyMessageArriving(topic, 0, 101L);
                CountDownLatch start = new CountDownLatch(1);
                Future<?> timeout = executor.submit(() -> {
                    start.await();
                    lmqService.handleFallback();
                    return null;
                });
                Future<?> notification = executor.submit(() -> {
                    start.await();
                    processPendingEvents(lmqService);
                    return null;
                });
                start.countDown();
                timeout.get(5, TimeUnit.SECONDS);
                notification.get(5, TimeUnit.SECONDS);
                assertThat(lmqService.getWatchRequestTable()).isEmpty();
                assertThat(lmqService.getPendingTimeoutRequests()).isEmpty();
                assertThat(lmqService.getFallbackIndexSize()).isZero();
            }
            verify(channel, times(100)).writeAndFlush(any());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testBlockedLmqInitialCheckDoesNotBlockDefaultNotification() throws Exception {
        String topic = MixAll.LMQ_PREFIX + "BLOCKED_INITIAL";
        CountDownLatch lmqChecking = new CountDownLatch(1);
        CountDownLatch releaseLmq = new CountDownLatch(1);
        CountDownLatch normalWritten = new CountDownLatch(1);
        when(messageStore.getMaxOffsetInQueue(topic, 0)).thenAnswer(invocation -> {
            lmqChecking.countDown();
            assertThat(releaseLmq.await(5, TimeUnit.SECONDS)).isTrue();
            return 100L;
        });
        doAnswer(invocation -> {
            normalWritten.countDown();
            return mock(ChannelFuture.class);
        }).when(channel).writeAndFlush(any());
        suspendWatchRequest(request(100L));
        processPendingEvents(defaultService);
        suspendWatchRequest(lmqRequest(topic, 100L, 60_000L, System.currentTimeMillis()));
        defaultService.start();
        lmqService.start();
        try {
            assertThat(lmqChecking.await(5, TimeUnit.SECONDS)).isTrue();
            notifyMessageArriving(TOPIC, 0, 101L);
            assertThat(normalWritten.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(defaultService.getWatchRequestTable()).isEmpty();
            assertThat(lmqService.getWatchRequestTable()).containsKey(topic);
        } finally {
            releaseLmq.countDown();
            defaultService.shutdown();
            lmqService.shutdown();
        }
    }

    @Test
    public void testBulkTimeoutLogsSummaryWithoutPerRequestInfo() throws Exception {
        // 兜底线程继承 ServiceThread 的日志对象，日志归属 Common logger。
        Logger logger = (Logger) LoggerFactory.getLogger(LoggerName.COMMON_LOGGER_NAME);
        Level previousLevel = logger.getLevel();
        CountDownLatch reported = new CountDownLatch(1);
        ListAppender<ILoggingEvent> appender = new ListAppender<ILoggingEvent>() {
            @Override
            protected void append(ILoggingEvent event) {
                super.append(event);
                if (event.getFormattedMessage().contains("LmqTopicWatchService fallback:")) {
                    reported.countDown();
                }
            }
        };
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.INFO);
        try {
            long now = System.currentTimeMillis();
            for (int i = 0; i < 100; i++) {
                String topic = MixAll.LMQ_PREFIX + "LOG_TIMEOUT_" + i;
                assertThat(suspendWatchRequest(lmqRequest(topic, 100L, 1L, now - 1000L))).isTrue();
                assertThat(suspendWatchRequest(lmqRequest(topic, 200L, 1L, now - 1000L))).isFalse();
            }
            assertThat(lmqService.getFallbackIndexSize()).isEqualTo(100L);
            assertThat(suspendWatchRequest(lmqRequest(MixAll.LMQ_PREFIX + "LOG_PENDING",
                100L, 60_000L, now))).isTrue();
            // 推进统计时刻，验证批量超时只输出汇总日志。
            ServiceThread scheduler = lmqService.getTopicWatchFallbackService();
            Field lastStats = TopicWatchFallbackService.class.getDeclaredField("lastStatsNanos");
            lastStats.setAccessible(true);
            lastStats.setLong(scheduler, System.nanoTime() - TimeUnit.SECONDS.toNanos(61));
            scheduler.start();
            assertThat(reported.await(5, TimeUnit.SECONDS)).isTrue();
            lmqService.shutdown();

            assertThat(appender.list).extracting(ILoggingEvent::getFormattedMessage)
                .anySatisfy(message -> assertThat(message).contains("LmqTopicWatchService fallback: requests=1",
                    "pendingEvents=101", "fallbackIndexSize=1", "costMillis="))
                .noneSatisfy(message -> assertThat(message).contains("LOG_TIMEOUT_"));
            assertThat(lmqService.getFallbackIndexSize()).isEqualTo(1L);
            verify(channel, times(100)).writeAndFlush(any());
        } finally {
            lmqService.shutdown();
            logger.detachAppender(appender);
            appender.stop();
            logger.setLevel(previousLevel);
        }
    }
}
