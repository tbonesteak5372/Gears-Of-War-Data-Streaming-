import json
from google.cloud import pubsub_v1
from python_scripts.gears_emulator import match_stats, create_json
import time 

def get_pubsub_auth():
    """Function thats connects to Pub/Sub"""
    publisher = pubsub_v1.PublisherClient()
    return publisher

def publish_data_to_topic(publisher, project_id = 'project-bb885080-1abb-4cf9-9a9', topic_id ='gears-topic'):

    """Function that Publishes data to topic """

    topic_path = publisher.topic_path(project_id, topic_id)
    data = match_stats()
    json_data = create_json(data)
    encode_json = json_data.encode("utf-8")
    future  =  publisher.publish(topic_path, encode_json)
    future.result()


def message_brokering(publisher):

    """Publish data to topic continously"""

    EVENTS_PER_SEC = 50
    SLEEP = 1 / EVENTS_PER_SEC

    i = 0
    while i <= 2000000:
        publish_data_to_topic(publisher)
        time.sleep(SLEEP)
        i += 1

def main():
    publisher = get_pubsub_auth()
    message_brokering(publisher)

if __name__ == "__main__":
    main()








