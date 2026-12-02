import os, json, pika, sys


RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_DEFAULT_USER', 'guest')
RABBITMQ_PASS = os.getenv('RABBITMQ_DEFAULT_PASS', 'guest')


def process_new_movie(ch, method, properties, body):
    movie_data = json.loads(body)

    print(f"\nMovie received: title='{movie_data.get('title', 'Unknown')}'")

    transcode_task = {
        'title': movie_data.get('title', 'Unknown'),
        'duration': movie_data.get('duration', 0),
        'resolution': movie_data.get('resolution', ''),
        'codec': movie_data.get('codec', '')
    }

    ch.queue_declare(queue='movies.transcode', durable=True)
    ch.basic_publish(
        exchange='',
        routing_key='movies.transcode',
        body=json.dumps(transcode_task),
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent)
    )

    print(f"Transcoding task for movie '{transcode_task['title']}' published to queue.")

    ch.basic_ack(delivery_tag=method.delivery_tag)

def main():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    
    channel.queue_declare(queue='movies.new', durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue='movies.new',
        on_message_callback=process_new_movie
    )

    print('Service started. Waiting for movies from "movies.new"...')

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
