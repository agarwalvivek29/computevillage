from textwrap import indent
from kafka import KafkaConsumer
from multiprocessing import Process
from models.task import Task
from utils.docker import create_network, pull_image, run_container, cleanup
import json
import signal
import atexit
import sys

consumer = KafkaConsumer(
    "worker",
    bootstrap_servers=["localhost:29092"],
    auto_offset_reset="earliest",
    group_id="worker-group",
    value_deserializer=lambda x: x.decode("utf-8") if x else None,
)

# Define signal handler that properly exits after cleanup
def signal_handler(signum, frame):
    print(f"\nReceived signal {signum}, cleaning up...")
    cleanup()
    print("Cleanup complete, exiting...")
    consumer.close()  # Close Kafka consumer gracefully
    sys.exit(0)

# Register signal handlers BEFORE starting the consumer loop
signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)
atexit.register(cleanup)

print("Waiting for messages...")
def docker_execution(message: Task):
    print(f"Executing task: {message.name}")
    try:
        pull_res = pull_image(message.image)
        print(f"Image pulled: {pull_res}")
        run_res = run_container(message)
        print(f"Container launched: {run_res}")
    except Exception as e:
        print(f"Error executing task: {e}")
        raise e

def initialize():
  try:
    print("Initializing Volunteer Worker...")
    cleanup()
    create_network()
    print("Volunteer Worker is ready to accept tasks...")
  except Exception as e:
    print(f"Error initializing Volunteer Worker: {e}")
    raise e

try:
    initialize()
    for message in consumer:
        print(f"Received: {message.value}")
        try:
            json_data = json.loads(message.value)
            print(f"JSON data: {json_data}")
            task = Task.model_validate_json(json.dumps(json_data))
            print(f"Task parsed successfully: {task.name} (ID: {task.id})")
            docker_execution(task)
        except Exception as e:
            print(f"Error parsing task: {e}")
            raise e
except KeyboardInterrupt:
    print("\nReceived KeyboardInterrupt, cleaning up...")
    cleanup()
    print("Cleanup complete, exiting...")
    consumer.close()
    sys.exit(0)