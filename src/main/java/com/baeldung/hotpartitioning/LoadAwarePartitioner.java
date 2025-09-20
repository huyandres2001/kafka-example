package com.baeldung.hotpartitioning;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class LoadAwarePartitioner implements Partitioner {
    
    private static final Logger logger = LoggerFactory.getLogger(LoadAwarePartitioner.class);
    
    private final Map<String, AtomicLong> keyCounters = new ConcurrentHashMap<>();
    private final Set<String> hotKeyPrefixes = Set.of(
        "customer-amazon", 
        "customer-walmart", 
        "customer-target",
        "user-enterprise"
    );
    
    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                        Object value, byte[] valueBytes, Cluster cluster) {
        
        if (keyBytes == null) {
            return Utils.toPositive(Utils.murmur2(valueBytes)) % 
                   cluster.partitionCountForTopic(topic);
        }
        
        String keyString = key.toString();
        int partitionCount = cluster.partitionCountForTopic(topic);
        
        // For known hot keys, use round-robin sub-partitioning
        if (isHotKey(keyString)) {
            long counter = keyCounters.computeIfAbsent(keyString, k -> new AtomicLong(0))
                                    .incrementAndGet();
            int partition = (int) (counter % partitionCount);
            logger.debug("Hot key {} assigned to partition {} (round-robin)", keyString, partition);
            return partition;
        }
        
        // Standard hash partitioning for other keys
        int partition = Utils.toPositive(Utils.murmur2(keyBytes)) % partitionCount;
        logger.debug("Standard key {} assigned to partition {} (hash)", keyString, partition);
        return partition;
    }
    
    private boolean isHotKey(String key) {
        return hotKeyPrefixes.stream().anyMatch(key::startsWith);
    }
    
    @Override
    public void close() {
        keyCounters.clear();
    }
    
    @Override
    public void configure(Map<String, ?> configs) {
        // Configuration can be added here if needed
    }
}