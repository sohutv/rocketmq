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

import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.ServiceThread;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.remoting.common.RemotingHelper;
import org.apache.rocketmq.remoting.netty.NettyRemotingAbstract;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.TopicWatchResponseHeader;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 封装 watch 请求的公共流程，每个子类实例独立持有请求表、通知队列和调度线程。
 */
public abstract class TopicWatchService extends ServiceThread {

    private static final Logger log = LoggerFactory.getLogger(LoggerName.BROKER_LOGGER_NAME);

    protected final BrokerController brokerController;
    /**
     * watch请求表
     */
    private final ConcurrentMap<String, TopicWatchRequest> watchRequestTable = new ConcurrentHashMap<>(1024);
    /**
     * 消息通知队列，防止阻塞消息分发线程
     */
    private final BlockingQueue<Runnable> pendingEvents = new LinkedBlockingQueue<>();
    private final TopicWatchFallbackService topicWatchFallbackService = new TopicWatchFallbackService();

    protected TopicWatchService(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 每个 topic 只保留一个 watch 请求；重复注册时拒绝新请求，保留旧请求。
     */
    public boolean suspendWatchRequest(TopicWatchRequest request) {
        AtomicBoolean registered = new AtomicBoolean();
        // 保障父子请求表一致性。
        watchRequestTable.compute(request.getTopic(), (topic, current) -> {
            if (current != null) {
                log.warn("duplicate watch request, topic={}, offset={}, channel={}", request.getTopic(), request.getQueueOffsetSnapshot(),
                        RemotingHelper.parseChannelRemoteAddr(request.getClientChannel()));
                return current;
            }
            onRegistered(request);
            request.getRequestCommand().setSuspended(true);
            registered.set(true);
            return request;
        });
        if (!registered.get()) {
            request.getRequestCommand().setSuspended(false);
            return false;
        }
        // 先注册再检查，避免丢失消息通知。
        pendingEvents.offer(() -> checkRequest(request));
        return true;
    }

    @Override
    public void start() {
        topicWatchFallbackService.start();
        super.start();
    }

    @Override
    public void shutdown() {
        shutdown(true);
    }

    @Override
    public void shutdown(boolean interrupt) {
        // 中断队列等待，确保线程退出。
        super.shutdown(true);
        topicWatchFallbackService.shutdown();
    }

    @Override
    public void run() {
        while (!isStopped()) {
            try {
                pendingEvents.take().run();
            } catch (InterruptedException e) {
                log.warn("interrupted", e);
            } catch (Throwable e) {
                log.error("exception", e);
            }
        }
    }

    public void notifyMessageArriving(String topic, int queueId, long maxOffset) {
        TopicWatchRequest request = watchRequestTable.get(topic);
        if (request == null) {
            return;
        }
        // 使用通知携带的 offset，不在消息分发线程查询存储或发送响应。
        if (matches(request, queueId, maxOffset) && request.markNotificationPending()) {
            pendingEvents.offer(() -> notify(request, queueId, maxOffset, false));
        }
    }

    public void notifyMasterOnline() {
        pendingEvents.offer(() -> {
            long begin = System.nanoTime();
            int requests = watchRequestTable.size();
            for (TopicWatchRequest request : watchRequestTable.values()) {
                notify(request, -1, -1L, false);
            }
            log.info("master online, requestsBefore={}, requestsAfter={}, costMillis={}",
                    requests, watchRequestTable.size(), TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin));
        });
    }

    /**
     * 初始检查及普通 topic 兜底扫描共用此流程。
     */
    protected final void checkRequest(TopicWatchRequest request) {
        if (watchRequestTable.get(request.getTopic()) != request) {
            return;
        }
        if (!request.getClientChannel().isActive()) {
            remove(request);
            return;
        }
        int readQueueNums = getReadQueueNums(request.getTopic());
        for (int queueId = 0; queueId < readQueueNums; queueId++) {
            try {
                long maxOffset = brokerController.getMessageStore().getMaxOffsetInQueue(request.getTopic(), queueId);
                if (matches(request, queueId, maxOffset)) {
                    notify(request, queueId, maxOffset, false);
                    return;
                }
            } catch (Throwable e) {
                log.error("failed to get max offset, topic={}, queueId={}", request.getTopic(), queueId, e);
            }
        }
        // 配置缺失或查询失败也需处理超时。
        if (System.currentTimeMillis() - request.getSuspendTimestamp() >= request.getTimeoutMillis()) {
            notify(request, -1, -1L, true);
        }
    }

    private boolean matches(TopicWatchRequest request, int queueId, long maxOffset) {
        return maxOffset >= 0 && maxOffset > request.getQueueOffsetSnapshot().getOrDefault(queueId, 0L);
    }

    private boolean remove(TopicWatchRequest request) {
        AtomicBoolean removed = new AtomicBoolean();
        // 保障父子请求表一致性，按请求身份删除。
        watchRequestTable.compute(request.getTopic(), (topic, current) -> {
            if (current != request) {
                return current;
            }
            onRemoved(request);
            removed.set(true);
            return null;
        });
        return removed.get();
    }

    void notify(TopicWatchRequest request, int queueId, long offset, boolean timedOut) {
        // 删除成功者负责响应，避免重复执行。
        if (!remove(request)) {
            return;
        }
        if (!request.getClientChannel().isActive()) {
            return;
        }
        try {
            RemotingCommand response = RemotingCommand.createResponseCommand(TopicWatchResponseHeader.class);
            TopicWatchResponseHeader responseHeader = (TopicWatchResponseHeader) response.readCustomHeader();
            response.setOpaque(request.getRequestCommand().getOpaque());
            response.markResponseType();
            if (timedOut) {
                response.setCode(ResponseCode.PULL_NOT_FOUND);
            } else {
                response.setCode(ResponseCode.SUCCESS);
                responseHeader.setTopic(request.getTopic());
                responseHeader.setQueueId(queueId);
                responseHeader.setOffset(offset);
                responseHeader.setBrokerName(brokerController.getBrokerConfig().getBrokerName());
            }
            NettyRemotingAbstract.writeResponse(request.getClientChannel(), request.getRequestCommand(), response,
                    future -> {
                        if (!future.isSuccess()) {
                            log.error("write response failed, topic={}, opaque={}, channel={}",
                                    request.getTopic(), request.getRequestCommand().getOpaque(),
                                    RemotingHelper.parseChannelRemoteAddr(request.getClientChannel()), future.cause());
                        }
                    }, brokerController.getBrokerMetricsManager().getRemotingMetricsManager());
        } catch (Throwable e) {
            log.error("wakeup failed, topic={}, opaque={}, channel={}", request.getTopic(),
                    request.getRequestCommand().getOpaque(), RemotingHelper.parseChannelRemoteAddr(request.getClientChannel()), e);
        }
    }

    protected abstract int getReadQueueNums(String topic);

    /**
     * 兜底处理：普通 topic 检查全部挂起请求；LMQ 只处理到期索引头部的请求。
     */
    protected abstract void handleFallback();

    protected abstract long getScanIntervalMillis();

    /**
     * 返回兜底扫描索引的当前大小，避免遍历索引。
     */
    protected long getFallbackIndexSize() {
        return 0;
    }

    /**
     * 注册锁内更新索引，仅限内存操作。
     */
    protected void onRegistered(TopicWatchRequest request) {
    }

    /**
     * 完成锁内清理索引，仅限内存操作。
     */
    protected void onRemoved(TopicWatchRequest request) {
    }

    protected final void wakeupFallbackService() {
        topicWatchFallbackService.wakeup();
    }

    @Override
    public String getServiceName() {
        String name = getClass().getSimpleName();
        if (brokerController != null && brokerController.getBrokerConfig().isInBrokerContainer()) {
            return brokerController.getBrokerIdentity().getIdentifier() + name;
        }
        return name;
    }

    protected final ConcurrentMap<String, TopicWatchRequest> getWatchRequestTable() {
        return watchRequestTable;
    }

    ServiceThread getTopicWatchFallbackService() {
        return topicWatchFallbackService;
    }

    BlockingQueue<Runnable> getPendingEvents() {
        return pendingEvents;
    }

    /**
     * 负责 watch 兜底调度、扫描计时和汇总日志。
     */
    class TopicWatchFallbackService extends ServiceThread {
        private final long STATS_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);
        private long lastStatsNanos = System.nanoTime();

        @Override
        public String getServiceName() {
            return TopicWatchService.this.getServiceName() + "FallbackService";
        }

        @Override
        public void run() {
            while (!isStopped()) {
                try {
                    waitForRunning(getScanIntervalMillis());
                    handleFallback();
                } catch (Throwable e) {
                    log.warn("{} service has exception.", getServiceName(), e);
                }
            }
        }

        /**
         * 兜底处理并记录扫描耗时和积压情况。
         */
        private void handleFallback() {
            long begin = System.nanoTime();
            try {
                TopicWatchService.this.handleFallback();
            } finally {
                long now = System.nanoTime();
                if (now - lastStatsNanos >= STATS_INTERVAL_NANOS) {
                    log.info("{} fallback: requests={}, pendingEvents={}, fallbackIndexSize={}, costMillis={}",
                            TopicWatchService.this.getServiceName(), getWatchRequestTable().size(),
                            getPendingEvents().size(), getFallbackIndexSize(),
                            TimeUnit.NANOSECONDS.toMillis(now - begin));
                    lastStatsNanos = now;
                }
            }
        }
    }
}
