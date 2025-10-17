from confluent_kafka import Consumer, Producer, KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic
import json
import logging
import datetime 
import os
from db.db import Database

key = 1


def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')


class Kafka:
    def __init__(self, bootstrap_servers, grp_id, client_id, username, password):
        print("inside kafka")
        self.db = Database()
        cons_conf = {
            'bootstrap.servers': bootstrap_servers,
            'group.id': grp_id,
            'auto.offset.reset': 'earliest',
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'PLAIN',
            'sasl.username': username,
            'sasl.password': password
        }
        prod_conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': client_id,
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'PLAIN',
            'sasl.username': username,
            'sasl.password': password
        }
        self.consumer = Consumer(cons_conf)
        self.producer = Producer(prod_conf)
        self.batch_size = int(os.environ.get('BATCH_SIZE', '10'))

         # Admin client for topic creation
        self.admin_client = AdminClient({
            'bootstrap.servers': bootstrap_servers,
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'PLAIN',
            'sasl.username': username,
            'sasl.password': password
        })


    def topic_exists(self, topic_name):
        metadata = self.admin_client.list_topics(timeout=10)
        return topic_name in metadata.topics

    def create_topic(self, topic_name, num_partitions=1, replication_factor=3):
        if self.topic_exists(topic_name):
            print(f"Topic already exists: {topic_name}")
            return

        new_topic = NewTopic(
            topic=topic_name,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
            config={
                "cleanup.policy": "delete",
                "retention.ms": "604800000"  # 7 days
            }
        )

        fs = self.admin_client.create_topics([new_topic])

        try:
            fs[topic_name].result()
            print(f"Created Kafka topic: {topic_name}")
        except KafkaException as e:
            # Ignore 'already exists' error
            if e.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"Topic already exists (caught in create_topic): {topic_name}")
            else:
                logging.error(f"Failed to create topic {topic_name}: {e}")

    def get_message_from_kafka_topic(self, topic):
        self.consumer.subscribe([topic])
        messages = []
        try:
            while True:
                if len(messages) == self.batch_size:
    
                    print("message returned..from kafka..")
                    opt_out_user_ids = self.db.get_opt_out_discord_user_ids()
                    print(f"Opt-out user IDs: {opt_out_user_ids}")


                    filtered_messages = [
                        msg for msg in messages  if int(msg.get("discord_user_id")) not in opt_out_user_ids
                    ]
                    if not filtered_messages:
                        logging.info(
                            "All messages were filtered (opted out). Waiting for more..."
                        )
                        messages.clear()
                        continue
                    print(f"Returning {len(filtered_messages)} filtered messages from Kafka...")
                    return filtered_messages

                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                elif msg.error():
                    logging.error("ERROR: %s".format(msg.error()))
                else:
                    # messages.append(json.loads(msg.value()))
                    try:
                        message_value = msg.value().decode('utf-8')
                        raw_data = message_value.split(",")
                        converted_message = {}
                        for i in raw_data:
                            if i.startswith(' time_start') or i.startswith(' time_end'):
                                temp = [x.strip() for x in i.split(":")]
                                converted_message[temp[0]] = temp[1] + \
                                    ":"+temp[2]+":"+temp[3]
                            else:
                                temp = i.split(":", 1)
                                converted_message[temp[0].strip(
                                )] = temp[1].strip()
                        messages.append(converted_message)
                        
                            
                    except UnicodeDecodeError as e:
                        logging.error(f"Failed to decode message: {e}")

                    except json.JSONDecodeError as e:
                        logging.error(f"Failed to parse message as JSON: {e}")

        except KeyboardInterrupt:
            pass
        
    def get_message_from_spotify_api_topic(self, topic):
        self.consumer.subscribe([topic])
        messages = []
        try:
            while True:
                if len(messages) == self.batch_size:
                    
                    print("message returned..from kafka..")
                    opt_out_user_ids = self.db.get_opt_out_discord_user_ids()
                    print(f"Opt-out user IDs: {opt_out_user_ids}")

                    filtered_messages = [
                        msg for msg in messages  if int(msg.get("discord_user_id")) not in opt_out_user_ids
                    ]
                    if not filtered_messages:
                        logging.info(
                            "All messages were filtered (opted out). Waiting for more..."
                        )
                        messages.clear()
                        continue
                    print(f"Returning {len(filtered_messages)} filtered messages from Kafka...")
                    return filtered_messages
               
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                elif msg.error():
                    logging.error("ERROR: %s".format(msg.error()))
                else:
                    # messages.append(json.loads(msg.value()))
                    try:
                        message_value = msg.value().decode('utf-8')
                        messages.append(json.loads(message_value))
                    except UnicodeDecodeError as e:
                        logging.error(f"Failed to decode message: {e}")

                    except json.JSONDecodeError as e:
                        logging.error(f"Failed to parse message as JSON: {e}")

        except KeyboardInterrupt:
            pass

    def send_message(self, topic, msg):
        self.topic = topic
        global key
        self.producer.produce(topic, key=str(key).encode(
            'utf-8'), value=json.dumps(msg).encode('utf-8'), callback=delivery_report)
        key += 1
        self.producer.poll(0)
        print('message send to kafka')
