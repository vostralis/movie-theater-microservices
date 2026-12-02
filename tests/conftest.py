import os
import json
import pika
import pytest
import time

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_DEFAULT_USER', 'guest')
RABBITMQ_PASS = os.getenv('RABBITMQ_DEFAULT_PASS', 'guest')

IN_QUEUE = "movies.transcode"
OUT_QUEUE = "movies.results"


class MovieTheaterClient:
    def __init__(self):
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        parameters = pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            credentials=credentials
        )

        self.connection = pika.BlockingConnection(parameters)
        self.channel = self.connection.channel()

        self.declare_queues([IN_QUEUE, OUT_QUEUE])
        self.purge_queues([IN_QUEUE, OUT_QUEUE])


    def declare_queues(self, queues: list) -> None:
        for q in queues:
            self.channel.queue_declare(queue=q, durable=True)


    def purge_queues(self, queues: list) -> None:
        for q in queues:
            self.channel.queue_purge(queue=q)


    def send_message(self, queue: str, data: dict) -> None:
        self.channel.basic_publish(
            exchange="",
            routing_key=queue,
            body=json.dumps(data),
            properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent)
        )


    def receive_message(self, queue: str, timeout: int = 5) -> dict:
        start_time = time.time()
        
        while time.time() - start_time < timeout:
            method_frame, _, body = self.channel.basic_get(queue=queue, auto_ack=True)
            
            if method_frame:
                return json.loads(body)

            time.sleep(0.1)

        raise TimeoutError(f"No message received from '{queue}' within {timeout} seconds")
    

    def close(self) -> None:
        self.connection.close()


@pytest.fixture
def client():
    c = MovieTheaterClient()
    yield c
    c.close()


@pytest.fixture
def make_movie():
    def _make(**overrides):
        movie = {
            "title": "Борат",
            "duration": 5040,
            "resolution": "1080p",
            "codec": "h264",
        }

        movie.update(overrides)
        return movie

    return _make
