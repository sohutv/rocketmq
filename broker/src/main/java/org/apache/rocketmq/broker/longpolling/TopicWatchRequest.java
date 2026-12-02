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

import io.netty.channel.Channel;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;

public class TopicWatchRequest implements Comparable<TopicWatchRequest> {

    /** 区分截止时间相同的请求。 */
    private static final AtomicLong SEQUENCE = new AtomicLong();
    private final long sequence = SEQUENCE.getAndIncrement();
    private final String topic;
    private final RemotingCommand requestCommand;
    private final Channel clientChannel;
    private final long timeoutMillis;
    private final long suspendTimestamp;
    /** 客户端提交 watch 时的 offset 快照，按队列 ID 索引。 */
    private final Map<Integer, Long> queueOffsetSnapshot;
    /**
     * 请求移除前防止同一消息触发重复通知事件。
     */
    private final AtomicBoolean notificationPending = new AtomicBoolean();

    public TopicWatchRequest(String topic, RemotingCommand requestCommand, Channel clientChannel,
        long timeoutMillis, long suspendTimestamp, Map<Integer, Long> queueOffsetSnapshot) {
        this.topic = topic;
        this.requestCommand = requestCommand;
        this.clientChannel = clientChannel;
        this.timeoutMillis = timeoutMillis;
        this.suspendTimestamp = suspendTimestamp;
        this.queueOffsetSnapshot = queueOffsetSnapshot != null ? queueOffsetSnapshot : Collections.emptyMap();
    }

    public String getTopic() {
        return topic;
    }

    public RemotingCommand getRequestCommand() {
        return requestCommand;
    }

    public Channel getClientChannel() {
        return clientChannel;
    }

    public long getTimeoutMillis() {
        return timeoutMillis;
    }

    public long getSuspendTimestamp() {
        return suspendTimestamp;
    }

    public Map<Integer, Long> getQueueOffsetSnapshot() {
        return queueOffsetSnapshot;
    }

    @Override
    public int compareTo(TopicWatchRequest other) {
        int result = Long.compare(getDeadlineMillis(), other.getDeadlineMillis());
        return result != 0 ? result : Long.compare(sequence, other.sequence);
    }

    long getDeadlineMillis() {
        return suspendTimestamp + timeoutMillis;
    }

    boolean markNotificationPending() {
        // 通知会结束请求，无需复位。
        return notificationPending.compareAndSet(false, true);
    }
}
