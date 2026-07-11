import threading, time, json, os, requests
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA_BROKER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
GEOFLINK_API_URL = os.getenv('GEOFLINK_API_URL', 'http://localhost:8000/geoflink/')
KSQLDB_URL   = os.getenv('KSQLDB_URL', 'http://ksqldb-server:8088')
TIMEOUT_SECONDS = 65

# static topics that always exist, rest are dynamic
HEALTH_TOPIC = 'robot_health'
REGISTRATION_TOPIC = 'robot_registration'
STATIC_TOPICS = {HEALTH_TOPIC, REGISTRATION_TOPIC}

class RobotManager:
    def __init__(self):
        self.robots = {}
        self.lock = threading.Lock()

        self.consumer = KafkaConsumer(
            HEALTH_TOPIC, REGISTRATION_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

    def _ensure_kafka_topic(self, topic_name: str):
        """Creates topic if it doesn't exist"""
        try:
            admin = KafkaAdminClient(bootstrap_servers=[KAFKA_BROKER])
        except Exception as e:
            print(f"[KAFKA] Can't connect with AdminClient: {e}")
            return

        try:
            existing = set(admin.list_topics())
            if topic_name in existing:
                return
            
            admin.create_topics([NewTopic(
                name=topic_name,
                num_partitions=2,
                replication_factor=1,
                topic_configs={"retention.ms": "3600000"}
            )])
            print(f"[KAFKA] Created topic: {topic_name}")
        except TopicAlreadyExistsError:
            pass
        except Exception as e:
            print(f"[KAFKA] Error on operation on topic: {e}")
        finally:
            admin.close()

    def _handle_registration(self, payload: dict):
        """Handle robot registration and create topics and streams"""
        serial = payload.get('serial_number')
        topics = payload.get('topics', [])
        
        for topic_def in topics:
            # handle both formats: string (old) or dict with schema (new)
            if isinstance(topic_def, str):
                # old format, name only, generic schema
                topic_name = topic_def
                schema = [
                    {'name': 'timestamp', 'type': 'BIGINT'},
                    {'name': 'data',      'type': 'VARCHAR'},
                ]
            else:
                topic_name = topic_def['name']
                schema     = topic_def['schema']

            if topic_name in STATIC_TOPICS:
                continue

            self._ensure_kafka_topic(topic_name)

        print(f"[ONLINE] Robot {serial} registered, topics: {[t if isinstance(t,str) else t['name'] for t in topics]}")

    def monitor_loop(self):
        while True:
            time.sleep(5)
            current_time = int(time.time() * 1000)
            with self.lock:
                for serial, data in self.robots.items():
                    if data['status'] == 'OFFLINE':
                        continue
                    if (current_time - data['last_ping']) / 1000.0 > TIMEOUT_SECONDS:
                        print(f"[ALERT] Robot {serial} OFFLINE!")
                        data['status'] = 'OFFLINE'

    def run(self):
        threading.Thread(target=self.monitor_loop, daemon=True).start()
        print("\n=== Robot Manager Active ===\n")

        for message in self.consumer:
            payload = message.value
            serial  = payload.get('serial_number')
            msg_type = payload.get('msg_type', 'PING')

            with self.lock:
                is_new = serial not in self.robots or self.robots[serial]['status'] == 'OFFLINE'

                if msg_type == 'REGISTRATION' or (is_new and 'topics' in payload):
                    self._handle_registration(payload)
                
                self.robots[serial] = {
                    'last_ping': payload.get('timestamp', int(time.time() * 1000)),
                    'status': 'ONLINE',
                    'topics': payload.get('topics', self.robots.get(serial, {}).get('topics', []))
                }

if __name__ == '__main__':
    try:
        Manager = RobotManager()
        Manager.run()
    except KeyboardInterrupt:
        print("\nShutting down...")