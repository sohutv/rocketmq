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
package org.apache.rocketmq.broker.processor;

import io.netty.channel.ChannelHandlerContext;
import java.util.Collections;
import java.util.Map;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.TypeReference;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.longpolling.TopicWatchRequest;
import org.apache.rocketmq.broker.longpolling.TopicWatchManager;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.constant.PermName;
import org.apache.rocketmq.common.help.FAQUrl;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.remoting.exception.RemotingCommandException;
import org.apache.rocketmq.remoting.netty.NettyRequestProcessor;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.TopicWatchRequestHeader;
import org.apache.rocketmq.remoting.protocol.header.TopicWatchResponseHeader;

public class TopicWatchProcessor implements NettyRequestProcessor {

    private static final Logger log = LoggerFactory.getLogger(LoggerName.BROKER_LOGGER_NAME);

    /** 客户端未指定超时（或非正）时的默认最大挂起时长 */
    private static final long DEFAULT_WATCH_TIMEOUT_MILLIS = 30_000L;

    private final BrokerController brokerController;
    private final TopicWatchManager topicWatchManager;

    public TopicWatchProcessor(BrokerController brokerController, TopicWatchManager topicWatchManager) {
        this.brokerController = brokerController;
        this.topicWatchManager = topicWatchManager;
    }

    @Override
    public boolean rejectRequest() {
        return false;
    }

    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request)
        throws RemotingCommandException {

        TopicWatchRequestHeader requestHeader =
            request.decodeCommandCustomHeader(TopicWatchRequestHeader.class);

        RemotingCommand response = RemotingCommand.createResponseCommand(TopicWatchResponseHeader.class);
        response.setOpaque(request.getOpaque());

        if (!PermName.isReadable(brokerController.getBrokerConfig().getBrokerPermission())) {
            response.setCode(ResponseCode.NO_PERMISSION);
            response.setRemark("the broker[" + brokerController.getBrokerConfig().getBrokerIP1() + "] watching topic is forbidden");
            return response;
        }

        String topic = requestHeader.getTopic();
        TopicConfig topicConfig = brokerController.getTopicConfigManager().selectTopicConfig(topic);
        if (topicConfig == null) {
            response.setCode(ResponseCode.TOPIC_NOT_EXIST);
            response.setRemark("topic[" + topic + "] not exist, apply first please! " + FAQUrl.suggestTodo(FAQUrl.APPLY_TOPIC_URL));
            return response;
        }

        if (!PermName.isReadable(topicConfig.getPerm())) {
            response.setCode(ResponseCode.NO_PERMISSION);
            response.setRemark("the topic[" + topic + "] watching message is forbidden");
            return response;
        }

        // 从 body 反序列化客户端传来的 queueId -> offset 快照
        Map<Integer, Long> queueOffsetSnapshot = Collections.emptyMap();
        byte[] body = request.getBody();
        if (body != null && body.length > 0) {
            try {
                queueOffsetSnapshot = JSON.parseObject(new String(body, java.nio.charset.StandardCharsets.UTF_8),
                    new TypeReference<Map<Integer, Long>>() {});
            } catch (Exception e) {
                log.warn("TopicWatchProcessor: failed to decode queueOffsetSnapshot, topic={}", topic, e);
            }
        }

        long timeoutMillis = requestHeader.getTimeoutMillis() != null && requestHeader.getTimeoutMillis() > 0
            ? requestHeader.getTimeoutMillis() : DEFAULT_WATCH_TIMEOUT_MILLIS;
        TopicWatchRequest watchRequest = new TopicWatchRequest(topic, request, ctx.channel(), timeoutMillis,
            System.currentTimeMillis(), queueOffsetSnapshot);
        if (!topicWatchManager.suspendWatchRequest(watchRequest)) {
            response.setCode(ResponseCode.POLLING_FULL);
            response.setRemark("topic[" + topic + "] already has an active watch on this broker");
            return response;
        }
        return null;
    }
}
