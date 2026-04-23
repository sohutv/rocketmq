package org.apache.rocketmq.broker.offset;

import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.ServiceThread;

public class ConsumerOffsetCleaner extends ServiceThread {
    private BrokerController brokerController;

    public ConsumerOffsetCleaner(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    @Override
    public void run() {
        log.info("ConsumerOffsetCleaner start");
        while (!this.isStopped()) {
            long runningTime = System.currentTimeMillis() - brokerController.getShouldStartTime();
            // base protection for restart
            if (runningTime < brokerController.getBrokerConfig().getCleanUnusedConsumerOffsetInitDelayMillis()) {
                this.waitForRunning(60 * 1000);
                continue;
            }
            try {
                brokerController.getConsumerOffsetManager().scanUnsubscribedTopic();
            } catch (Throwable e) {
                log.error("ConsumerOffsetCleaner", e);
            }
            this.waitForRunning(brokerController.getBrokerConfig().getCleanUnusedConsumerOffsetIntervalMillis());
        }
        log.info("ConsumerOffsetCleaner end");
    }
}
