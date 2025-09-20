package com.bharath.kafka.orderproducer.customserializers;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.Utils;

public class VIPPartitioner implements Partitioner {

	@Override
	public void configure(Map<String, ?> configs) {
		// TODO Auto-generated method stub

	}

	@Override
	public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
		// TODO Auto-generated method stub
		List<PartitionInfo> partitions = cluster.availablePartitionsForTopic(topic);
	    int numPartitions = partitions.size();

	    if ("Sumit".equalsIgnoreCase((String) key)) {
	        // Ensure the partition exists
	    	System.out.println("Sumit.equalsIgnoreCase((String) key)\n");
	    	return 5;
	        //return Math.min(5, numPartitions - 1);
	    }

	    // Ensure the result is a valid partition index
	   return Math.abs(Utils.murmur2(keyBytes)) % numPartitions;
	}

	private String String(Object key) {
		// TODO Auto-generated method stub
		return null;
	}

	@Override
	public void close() {
		// TODO Auto-generated method stub

	}

}
