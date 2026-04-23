package org.apache.rocketmq.broker.lmq;

import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.store.queue.RocksDBConsumeQueueStore;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class RocksDBLmqLifecycleManager extends AbstractLmqLifecycleManager {

    public RocksDBLmqLifecycleManager(BrokerController brokerController) {
        super(brokerController);
    }

    @Override
    public LmqTopicList collectExpiredLmqTopic() {
        List<String> lmqToDelete = new ArrayList<>();
        Map<String, Long> maxCqOffsetTable = ((RocksDBConsumeQueueStore) messageStore.getQueueStore())
                .getRocksDBConsumeQueueOffsetTable().getTopicQueueMaxCqOffset();
        Iterator<Map.Entry<String, Long>> iterator = maxCqOffsetTable.entrySet().iterator();
        int lmqCount = 0;
        while (iterator.hasNext()) {
            Map.Entry<String, Long> entry = iterator.next();
            String queueAndQid = entry.getKey();
            String lmqName = queueAndQid.substring(0, queueAndQid.lastIndexOf("-"));
            if (!MixAll.isLmq(lmqName)) {
                continue;
            }
            ++lmqCount;
            if (isLmqTopicExpired(lmqName, entry.getValue() + 1)) {
                lmqToDelete.add(lmqName);
            }
        }
        return new LmqTopicList(lmqCount, lmqToDelete);
    }
}
