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
import org.apache.rocketmq.common.TopicConfig;

/** 普通 topic 直接扫描自己的请求表，不维护额外的扫描索引。 */
public class DefaultTopicWatchService extends TopicWatchService {
    public DefaultTopicWatchService(BrokerController brokerController) {
        super(brokerController);
    }

    @Override
    protected int getReadQueueNums(String topic) {
        TopicConfig config = brokerController.getTopicConfigManager().selectTopicConfig(topic);
        return config == null ? 0 : config.getReadQueueNums();
    }

    @Override
    protected void handleFallback() {
        for (TopicWatchRequest request : getWatchRequestTable().values()) {
            checkRequest(request);
        }
    }

    @Override
    protected long getScanIntervalMillis() {
        return brokerController.getBrokerConfig().getShortPollingTimeMills();
    }
}