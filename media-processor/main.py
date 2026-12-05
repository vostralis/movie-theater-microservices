import os, json, pika, sys

from opentelemetry.instrumentation.pika import PikaInstrumentor
from opentelemetry import trace

from db import init_db, get_task_by_movie_id, list_tasks
import logic

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_DEFAULT_USER', 'guest')
RABBITMQ_PASS = os.getenv('RABBITMQ_DEFAULT_PASS', 'guest')

QUEUE_TRANSCODE = 'movies.transcode'
QUEUE_RESULTS = 'movies.results'
QUEUE_REQUESTS = 'media.requests'

tracer = trace.get_tracer(__name__)

def publish(ch, queue: str, payload: dict) -> None:
    ch.queue_declare(queue=queue, durable=True)
    ch.basic_publish(
        exchange='',
        routing_key=queue,
        body=json.dumps(payload),
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent)
    )

def task_summary(row) -> dict:
    return {
        'movie_id': row['id'],
        'title': row['title'],
        'duration': row['duration'],
        'resolution': row['resolution'],
        'codec': row['codec'],
        'output_resolutions': logic.RESOLUTIONS.get(row['resolution'], []),
    }


def process_transcode_message(ch, method, properties, body):
    task = json.loads(body)

    print(f"\nTask accepted: '{task.get('title', 'Unknown')}'")
    print(
        f"Parameters: resolution {task.get('resolution')}, "
        f"codec {task.get('codec')}, duration {task.get('duration')}"
    )

    with tracer.start_as_current_span("media.process_video_task") as span:
        span.set_attribute("movie.title", task.get("title") or "Unknown")
        span.set_attribute("movie.resolution", task.get("resolution") or "")
        span.set_attribute("movie.codec", str(task.get("codec") or ""))
                           
        result = logic.process_video_task(task)

        span.set_attribute("movie.status", result["status"])

        if result["movie_id"] is not None:
            span.set_attribute("movie.id", result["movie_id"])

        if result["error_reason"]:
            span.set_attribute("movie.error_reason", result["error_reason"])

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

        publish(ch, QUEUE_RESULTS, result)
    
    ch.basic_ack(delivery_tag=method.delivery_tag)


def process_media_request(ch, method, properties, body):
    request = json.loads(body)
    reply_to = request.get('reply_to')
    request_type = request.get('type')

    if request_type == 'task_list':
        reply = {
            'tasks': [task_summary(row) for row in list_tasks()],
        }
    elif request_type == 'task_status':
        movie_id = request.get('movie_id')
        row = get_task_by_movie_id(movie_id) if isinstance(movie_id, int) else None
        reply = {
            'found': row is not None,
            'task': task_summary(row) if row else None,
        }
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
    init_db()

    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    PikaInstrumentor.instrument_channel(channel)

    for queue in (QUEUE_TRANSCODE, QUEUE_RESULTS, QUEUE_REQUESTS):
        channel.queue_declare(queue=queue, durable=True)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue=QUEUE_TRANSCODE,
        on_message_callback=process_transcode_message
    )

    channel.basic_consume(
        queue=QUEUE_REQUESTS,
        on_message_callback=process_media_request
    )

    print("Service started. Waiting for transcode tasks and media requests...")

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
