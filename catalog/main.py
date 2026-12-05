import os, json, pika, sys

from opentelemetry.instrumentation.pika import PikaInstrumentor

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_DEFAULT_USER', 'guest')
RABBITMQ_PASS = os.getenv('RABBITMQ_DEFAULT_PASS', 'guest')

QUEUE_UPLOAD = 'movies.new'
QUEUE_TRANSCODE = 'movies.transcode'
QUEUE_REQUESTS = 'catalog.requests'

RESOLUTIONS = {
    '4K': ['4K', '1080p', '720p', '480p'],
    '1080p': ['1080p', '720p', '480p'],
    '720p': ['720p', '480p'],
    '480p': ['480p'],
}

SUPPORTED_CODECS = ['h264', 'h265', 'vp9', 'av1']

def publish(ch, queue: str, payload: dict) -> None:
    ch.queue_declare(queue=queue, durable=True)
    ch.basic_publish(
        exchange='',
        routing_key=queue,
        body=json.dumps(payload),
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent)
    )


def process_new_movie(ch, method, properties, body):
    movie_data = json.loads(body)

    print(f"\nMovie received: title='{movie_data.get('title', 'Unknown')}'")

    transcode_task = {
        'title': movie_data.get('title', 'Unknown'),
        'duration': movie_data.get('duration', 0),
        'resolution': movie_data.get('resolution', ''),
        'codec': movie_data.get('codec', ''),
    }

    publish(ch, QUEUE_TRANSCODE, transcode_task)
    print(f"Transcoding task for movie '{transcode_task['title']}' published to queue.")

    ch.basic_ack(delivery_tag=method.delivery_tag)


def process_catalog_request(ch, method, properties, body):
    request = json.loads(body)
    reply_to = request.get('reply_to')
    request_type = request.get('type')

    if request_type == 'catalog_codecs':
        reply = {'codecs': SUPPORTED_CODECS}
    elif request_type == 'catalog_resolutions':
        reply = {'resolutions': RESOLUTIONS}
    else:
        reply = {'error': f'Unknown request type: {request_type}'}

    if reply_to:
        ch.basic_publish(
            exchange='',
            routing_key=reply_to,
            body=json.dumps(reply),
            properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent)
        )

    ch.basic_ack(delivery_tag=method.delivery_tag)


def main():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    PikaInstrumentor.instrument_channel(channel)

    for queue in (QUEUE_UPLOAD, QUEUE_TRANSCODE, QUEUE_REQUESTS):
        channel.queue_declare(queue=queue, durable=True)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue=QUEUE_UPLOAD,
        on_message_callback=process_new_movie
    )

    channel.basic_consume(
        queue=QUEUE_REQUESTS,
        on_message_callback=process_catalog_request
    )

    print('Service started. Waiting for uploads and catalog requests...')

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
