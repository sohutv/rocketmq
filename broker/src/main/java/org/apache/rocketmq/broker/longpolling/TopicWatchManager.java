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
import org.apache.rocketmq.common.MixAll;

/** 统一管理不同 topic 类型的 watch 服务。 */
public class TopicWatchManager {
    private final TopicWatchService defaultTopicWatchService;
    private final TopicWatchService lmqTopicWatchService;

    public TopicWatchManager(BrokerController brokerController) {
        this(new DefaultTopicWatchService(brokerController), new LmqTopicWatchService(brokerController));
    }

    TopicWatchManager(TopicWatchService defaultTopicWatchService, TopicWatchService lmqTopicWatchService) {
        this.defaultTopicWatchService = defaultTopicWatchService;
        this.lmqTopicWatchService = lmqTopicWatchService;
    }

    public boolean suspendWatchRequest(TopicWatchRequest request) {
        return selectService(request.getTopic()).suspendWatchRequest(request);
    }

    public void notifyMessageArriving(String topic, int queueId, long maxOffset) {
        selectService(topic).notifyMessageArriving(topic, queueId, maxOffset);
    }

    public void notifyMasterOnline() {
        defaultTopicWatchService.notifyMasterOnline();
        lmqTopicWatchService.notifyMasterOnline();
    }

    public void start() {
        defaultTopicWatchService.start();
        lmqTopicWatchService.start();
    }

    public void shutdown() {
        shutdown(true);
    }

    public void shutdown(boolean interrupt) {
        defaultTopicWatchService.shutdown(interrupt);
        lmqTopicWatchService.shutdown(interrupt);
    }

    private TopicWatchService selectService(String topic) {
        return MixAll.isLmq(topic) ? lmqTopicWatchService : defaultTopicWatchService;
    }
}
