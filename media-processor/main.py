import os, json, pika, sys

from db import init_db
import logic

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_DEFAULT_USER', 'guest')
RABBITMQ_PASS = os.getenv('RABBITMQ_DEFAULT_PASS', 'guest')


def process_transcode_message(ch, method, properties, body):
    task = json.loads(body)

    print(f"\nTask accepted: '{task.get('title', 'Unknown')}'")
    print(
        f"Parameters: resolution {task.get('resolution')}, "
        f"codec {task.get('codec')}, duration {task.get('duration')}"
    )

    result = logic.process_video_task(task)

    if result['status'] == 'COMPLETED':
        print(
            f"Task completed: movie #{result['movie_id']} -> "
            f"{', '.join(result['output_resolutions'])}"
        )
    else:
        print(
            f"Task rejected for '{result.get('title', 'Unknown')}': "
            f"{result.get('error_reason')}"
        )

    ch.queue_declare(queue='movies.results', durable=True)
    ch.basic_publish(
        exchange='',
        routing_key='movies.results',
        body=json.dumps(result),
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent)
    )

    ch.basic_ack(delivery_tag=method.delivery_tag)

def main():
    init_db()

    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    channel.queue_declare(queue='movies.transcode', durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue='movies.transcode',
        on_message_callback=process_transcode_message
    )
    
    print("Service started. Waiting for tasks from 'movies.transcode'...")

    channel.start_consuming()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('Interrupted')
        try:
            sys.exit(0)
        except SystemExit:
            os._exit(0)
