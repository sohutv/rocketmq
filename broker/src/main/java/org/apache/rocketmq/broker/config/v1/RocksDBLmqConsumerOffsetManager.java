package org.apache.rocketmq.broker.config.v1;

import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.store.queue.RocksDBConsumeQueueOffsetTable;
import org.apache.rocketmq.store.queue.RocksDBConsumeQueueStore;

import java.util.concurrent.ConcurrentMap;

public class RocksDBLmqConsumerOffsetManager extends RocksDBConsumerOffsetManager {
    public RocksDBLmqConsumerOffsetManager(BrokerController brokerController, boolean useSingleRocksDB, String storePathRootDir) {
        super(brokerController, useSingleRocksDB, storePathRootDir);
    }

    public RocksDBLmqConsumerOffsetManager(BrokerController brokerController, boolean useSingleRocksDBForAllConfigs) {
        super(brokerController, useSingleRocksDBForAllConfigs);
    }

    public RocksDBLmqConsumerOffsetManager(BrokerController brokerController) {
        super(brokerController);
    }

    public boolean isConsumerOffsetValid(String group, String topic, ConcurrentMap<Integer, Long> queueOffset) {
        if (!MixAll.isLmq(topic)) {
            return true;
        }
        if (isSubscriptionExist(group, topic)) {
            return true;
        }
        Long consumeOffset = queueOffset.get(MixAll.LMQ_QUEUE_ID);
        if (consumeOffset == null) {
            log.error("topic:{} no consumer offset", topic);
            return false;
        }
        try {
            RocksDBConsumeQueueOffsetTable consumeQueueOffsetTable = ((RocksDBConsumeQueueStore)
                    brokerController.getMessageStore().getQueueStore()).getRocksDBConsumeQueueOffsetTable();
            Long maxOffset = consumeQueueOffsetTable.getMaxCqOffset(topic, MixAll.LMQ_QUEUE_ID);
            // topic不存在
            if (maxOffset == null) {
                return false;
            }
            return consumeOffset <= maxOffset;
        } catch (Exception e) {
            log.error("topic:{} consumer max offset error", topic, e);
            return true;
        }
    }
}
