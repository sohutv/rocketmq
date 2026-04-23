package org.apache.rocketmq.broker.lmq;

import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.store.queue.ConsumeQueueInterface;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;

public class LmqLifecycleManager extends AbstractLmqLifecycleManager {

    public LmqLifecycleManager(BrokerController brokerController) {
        super(brokerController);
    }

    @Override
    public LmqTopicList collectExpiredLmqTopic() {
        List<String> lmqToDelete = new ArrayList<>();
        Iterator<Map.Entry<String, ConcurrentMap<Integer, ConsumeQueueInterface>>> iterator =
                messageStore.getQueueStore().getConsumeQueueTable().entrySet().iterator();
        int lmqCount = 0;
        while (iterator.hasNext()) {
            Map.Entry<String, ConcurrentMap<Integer, ConsumeQueueInterface>> entry = iterator.next();
            String lmqName =  entry.getKey();
            if (!MixAll.isLmq(lmqName)) {
                continue;
            }
            Map<Integer, ConsumeQueueInterface> map = entry.getValue();
            if (map.size() != 1 || null == map.get(MixAll.LMQ_QUEUE_ID)) {
                LOGGER.warn("unexpected lmq count. {}", lmqName);
                continue;
            }
            ++lmqCount;
            if (isLmqTopicExpired(lmqName, map.get(MixAll.LMQ_QUEUE_ID).getMaxOffsetInQueue())) {
                lmqToDelete.add(lmqName);
            }
        }
        return new LmqTopicList(lmqCount, lmqToDelete);
    }
}
