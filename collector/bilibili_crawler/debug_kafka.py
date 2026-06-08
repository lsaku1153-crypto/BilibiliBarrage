"""Debug script: Inspect Kafka topic for Spark consumer issues"""
from kafka import KafkaConsumer, TopicPartition
import json

consumer = KafkaConsumer(
    bootstrap_servers='192.168.88.134:9092',
    auto_offset_reset='latest',
    enable_auto_commit=False,
    consumer_timeout_ms=5000,
    group_id='debug-inspector-002'
)

tp = TopicPartition('bilibili.danmaku.raw', 0)
consumer.assign([tp])

end_offset = consumer.end_offsets([tp])[tp]
begin_offset = consumer.beginning_offsets([tp])[tp]
print(f'Partition 0: begin_offset={begin_offset}, end_offset={end_offset}, total={end_offset - begin_offset}')

# Read 3 messages near the end
if end_offset > begin_offset:
    read_from = max(begin_offset, end_offset - 3)
    consumer.seek(tp, read_from)
    print(f'Reading messages from offset {read_from}...')
    count = 0
    for msg in consumer:
        val = msg.value.decode('utf-8', errors='replace')
        try:
            obj = json.loads(val)
            print(f'  offset={msg.offset}: pool={obj.get("danmaku_pool")}, mode={obj.get("danmaku_mode")}, up_id={obj.get("up_id")}, text_len={len(obj.get("danmaku_text", ""))}')
        except Exception as e:
            print(f'  offset={msg.offset}: JSON parse error: {e}')
        count += 1
        if count >= 3:
            break

# Check the Spark consumer group position
print()
print('Checking spark consumer group...')
spark_consumer = KafkaConsumer(
    bootstrap_servers='192.168.88.134:9092',
    group_id='bilibili-opinion-spark-streaming',
    enable_auto_commit=False,
    consumer_timeout_ms=5000,
)
spark_consumer.subscribe(['bilibili.danmaku.raw'])
spark_consumer.poll(100)  # trigger assignment
assigned = spark_consumer.assignment()
if assigned:
    for tp in assigned:
        committed = spark_consumer.committed(tp)
        position = spark_consumer.position(tp)
        end = spark_consumer.end_offsets([tp])[tp]
        print(f'  Partition {tp.partition}: committed={committed}, position={position}, end={end}')
else:
    print('  No partitions assigned yet')

spark_consumer.close()
consumer.close()
