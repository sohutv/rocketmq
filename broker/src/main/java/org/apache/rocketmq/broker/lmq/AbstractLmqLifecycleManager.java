package org.apache.rocketmq.broker.lmq;

import com.google.common.collect.Sets;
import org.apache.commons.lang3.math.NumberUtils;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.ServiceThread;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.queue.ConsumeQueueInterface;

import java.util.List;
import java.util.Set;

import static org.apache.rocketmq.common.TopicAttributes.LMQ_EXPIRATION_ATTRIBUTE;

public abstract class AbstractLmqLifecycleManager extends ServiceThread {
    protected static final Logger LOGGER = LoggerFactory.getLogger(LoggerName.BROKER_LOGGER_NAME);

    protected final BrokerController brokerController;
    protected MessageStore messageStore;

    public AbstractLmqLifecycleManager(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    public void init() {
        this.messageStore = brokerController.getMessageStore();
        assert messageStore != null;
    }

    public abstract LmqTopicList collectExpiredLmqTopic();

    public void cleanExpiredLmqTopic() {
        try {
            LmqTopicList list = collectExpiredLmqTopic();
            LOGGER.info("collect lmq topic, size:{}, expired:{}", list.getTotalCount(), list.getExpiredTopics().size());
            list.getExpiredTopics().forEach(this::deleteLmq);
            if (!list.getExpiredTopics().isEmpty()) {
                messageStore.getQueueStore().flush();
            }
        } catch (Exception e) {
            LOGGER.error("cleanExpiredLmqTopic error", e);
        }
    }

    @Override
    public void run() {
        LOGGER.info("Start checking lmq ttl.");
        while (!this.isStopped()) {
            long runningTime = System.currentTimeMillis() - brokerController.getShouldStartTime();
            // base protection for restart
            if (runningTime < brokerController.getBrokerConfig().getLmqExpireCheckInitDelayMillis()) {
                this.waitForRunning(20 * 1000);
                continue;
            }
            cleanExpiredLmqTopic();
            this.waitForRunning(brokerController.getBrokerConfig().getLmqExpireCheckIntervalMillis());
        }
        LOGGER.info("End checking lmq ttl.");
    }

    public boolean isLmqTopicExpired(String lmqName, long maxOffset) {
        long latestStoreTime = 0;
        if (maxOffset <= 0) {
            LOGGER.warn("unexpected condition, max offset <= 0, {}, {}", lmqName, maxOffset);
            ConsumeQueueInterface consumeQueueInterface = messageStore.getConsumeQueue(lmqName, MixAll.LMQ_QUEUE_ID);
            if (consumeQueueInterface == null) {
                LOGGER.warn("consume queue is null, {}, {}", lmqName, maxOffset);
                return false;
            }
            latestStoreTime = consumeQueueInterface.getCreateTime();
        } else {
            latestStoreTime = messageStore.getMessageStoreTimeStamp(lmqName, MixAll.LMQ_QUEUE_ID, maxOffset - 1);
        }
        long lmqExpirationMillis = getLmqExpirationMinutes(lmqName) * 60 * 1000;
        long inactiveTime = System.currentTimeMillis() - latestStoreTime;
        if (inactiveTime < lmqExpirationMillis) {
            return false;
        }
        if (hasConsumer(lmqName)) {
            return false;
        }
        return true;
    }

    private long getLmqExpirationMinutes(String lmqName) {
        int index = lmqName.indexOf("$");
        if (index >= 0) {
            String topicName = lmqName.substring(MixAll.LMQ_PREFIX.length(), index);
            TopicConfig topicConfig = brokerController.getTopicConfigManager().selectTopicConfig(topicName);
            if (topicConfig != null) {
                String expirationString = topicConfig.getAttributes().get(LMQ_EXPIRATION_ATTRIBUTE.getName());
                long expiration = NumberUtils.toLong(expirationString);
                if (expiration > 0) {
                    return expiration;
                }
            }
        }
        return brokerController.getBrokerConfig().getLmqExpirationMinutes();
    }

    public void deleteLmq(String lmqName) {
        try {
            brokerController.getConsumerOffsetManager().removeOffsetByTopic(lmqName);
            messageStore.deleteTopics(Sets.newHashSet(lmqName));
            brokerController.getConsumerOffsetManager().clearPullOffset(MixAll.TOOLS_CONSUMER_GROUP, lmqName);
            brokerController.getConsumerManager().getTopicGroupTable().remove(lmqName);
            LOGGER.info("delete lmq finish. {}", lmqName);
        } catch (Exception e) {
            LOGGER.error("delete lmq error. {}", lmqName, e);
        }
    }

    public boolean hasConsumer(String lmqName) {
        Set<String> consumerGroups = brokerController.getConsumerManager().queryTopicConsumeByWho(lmqName);
        return consumerGroups.stream()
                .anyMatch(group -> brokerController.getConsumerManager().getConsumerGroupInfo(group) != null);
    }

    public class LmqTopicList {
        private int totalCount;
        private List<String> expiredTopics;

        public LmqTopicList(int totalCount, List<String> expiredTopics) {
            this.totalCount = totalCount;
            this.expiredTopics = expiredTopics;
        }

        public int getTotalCount() {
            return totalCount;
        }

        public void setTotalCount(int totalCount) {
            this.totalCount = totalCount;
        }

        public List<String> getExpiredTopics() {
            return expiredTopics;
        }

        public void setExpiredTopics(List<String> expiredTopics) {
            this.expiredTopics = expiredTopics;
        }
    }
}
