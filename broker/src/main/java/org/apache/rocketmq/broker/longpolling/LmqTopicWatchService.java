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

import java.util.Iterator;
import java.util.NavigableSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.LongAdder;

/** LMQ 按到期顺序处理超时，不周期查询 offset，也不全量扫描请求表。 */
public class LmqTopicWatchService extends TopicWatchService {
    /** 等待超时处理的请求 */
    private final NavigableSet<TopicWatchRequest> pendingTimeoutRequests = new ConcurrentSkipListSet<>();
    // 单独计数，避免日志调用跳表 size() 全量遍历。
    private final LongAdder pendingTimeoutRequestCount = new LongAdder();

    public LmqTopicWatchService(BrokerController brokerController) {
        super(brokerController);
    }

    @Override
    protected int getReadQueueNums(String topic) {
        return 1;
    }

    @Override
    protected void onRegistered(TopicWatchRequest request) {
        if (pendingTimeoutRequests.add(request)) {
            pendingTimeoutRequestCount.increment();
        }
        wakeupFallbackService();
    }

    @Override
    protected void onRemoved(TopicWatchRequest request) {
        if (pendingTimeoutRequests.remove(request)) {
            pendingTimeoutRequestCount.decrement();
        }
    }

    @Override
    protected void handleFallback() {
        TopicWatchRequest request;
        while ((request = firstTimeoutRequest()) != null) {
            if (request.getDeadlineMillis() > System.currentTimeMillis()) {
                return;
            }
            // 由完成流程统一清理请求和索引。
            notify(request, -1, -1L, true);
        }
    }

    @Override
    protected long getScanIntervalMillis() {
        TopicWatchRequest request = firstTimeoutRequest();
        // 注册时主动唤醒，最多等待一秒兜底。
        return request == null ? 1000L : Math.max(1L, Math.min(1000L,
            request.getDeadlineMillis() - System.currentTimeMillis()));
    }

    private TopicWatchRequest firstTimeoutRequest() {
        // 使用弱一致迭代器，避免并发删除导致 first() 抛异常。
        Iterator<TopicWatchRequest> iterator = pendingTimeoutRequests.iterator();
        return iterator.hasNext() ? iterator.next() : null;
    }

    @Override
    protected long getFallbackIndexSize() {
        return pendingTimeoutRequestCount.sum();
    }

    NavigableSet<TopicWatchRequest> getPendingTimeoutRequests() {
        return pendingTimeoutRequests;
    }
}
