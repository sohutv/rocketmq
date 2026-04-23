package org.apache.rocketmq.remoting.protocol.body;

import org.apache.rocketmq.remoting.protocol.RemotingSerializable;

import java.util.List;

public class GroupPageList extends RemotingSerializable {
    private int total;
    private List<ConsumerConnection> groupList;

    public int getTotal() {
        return total;
    }

    public void setTotal(int total) {
        this.total = total;
    }

    public List<ConsumerConnection> getGroupList() {
        return groupList;
    }

    public void setGroupList(List<ConsumerConnection> groupList) {
        this.groupList = groupList;
    }
}
