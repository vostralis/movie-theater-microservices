import json, os, pika, time
from flask import Flask, jsonify, request

from opentelemetry.instrumentation.pika import PikaInstrumentor

app = Flask(__name__)

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_USER = os.getenv('RABBITMQ_DEFAULT_USER', 'guest')
RABBITMQ_PASS = os.getenv('RABBITMQ_DEFAULT_PASS', 'guest')

QUEUE_UPLOAD = 'movies.new'
QUEUE_CATALOG_REQUESTS = 'catalog.requests'
QUEUE_MEDIA_REQUESTS = 'media.requests'

RPC_TIMEOUT = 5


def get_connection():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials
    )

    return pika.BlockingConnection(parameters)


def publish(queue: str, payload: dict) -> None:
    connection = get_connection()
    try:
        channel = connection.channel()
        PikaInstrumentor.instrument_channel(channel)
        channel.queue_declare(queue=queue, durable=True)
        channel.basic_publish(
            exchange='',
            routing_key=queue,
            body=json.dumps(payload),
            properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent)
        )

    finally:
        connection.close()


def rpc(request_queue: str, payload: dict, timeout: int = RPC_TIMEOUT):
    connection = get_connection()

    try:
        channel = connection.channel()
        PikaInstrumentor.instrument_channel(channel)
        channel.queue_declare(queue=request_queue, durable=True)

        reply_queue = channel.queue_declare(queue='', exclusive=True).method.queue
        message = dict(payload)
        message['reply_to'] = reply_queue

        channel.basic_publish(
            exchange='',
            routing_key=request_queue,
            body=json.dumps(message),
            properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent)
        )

        deadline = time.time() + timeout
        while time.time() < deadline:
            method_frame, _, body = channel.basic_get(
                queue=reply_queue,
                auto_ack=True,
            )
            if method_frame:
                return json.loads(body)
            time.sleep(0.05)

        return None

    finally:
        connection.close()


@app.route('/movies/upload', methods=['POST'])
def upload_movie():
    data = request.get_json(silent=True)
    if not data:
        return jsonify({'error': 'Request body is missing or contains invalid JSON'}), 400

    required = ('title', 'duration', 'resolution', 'codec')
    missing = [field for field in required if field not in data]
    if missing:
        return jsonify({'error': f'Missing fields: {", ".join(missing)}'}), 400

    if not isinstance(data['title'], str) or not data['title']:
        return jsonify({'error': 'title must be a non-empty string'}), 400
    if not isinstance(data['duration'], int) or isinstance(data['duration'], bool) or data['duration'] <= 0:
        return jsonify({'error': 'duration must be a positive integer'}), 400
    if not isinstance(data['resolution'], str) or not data['resolution']:
        return jsonify({'error': 'resolution must be a non-empty string'}), 400
    if not isinstance(data['codec'], str) or not data['codec']:
        return jsonify({'error': 'codec must be a non-empty string'}), 400

    message = {field: data[field] for field in required}

    try:
        publish(QUEUE_UPLOAD, message)
    except Exception as e:
        return jsonify({'error': str(e)}), 503

    return jsonify({
        'status': 'accepted',
        'message': 'Movie upload request queued successfully'
    }), 202


@app.route('/catalog/codecs', methods=['GET'])
def catalog_codecs():
    try:
        reply = rpc(QUEUE_CATALOG_REQUESTS, {'type': 'catalog_codecs'})
    except Exception as e:
        return jsonify({'error': str(e)}), 503

    if reply is None:
        return jsonify({'error': 'Catalog did not reply in time'}), 504

    return jsonify(reply), 200


@app.route('/catalog/resolutions', methods=['GET'])
def catalog_resolutions():
    try:
        reply = rpc(QUEUE_CATALOG_REQUESTS, {'type': 'catalog_resolutions'})
    except Exception as e:
        return jsonify({'error': str(e)}), 503

    if reply is None:
        return jsonify({'error': 'Catalog did not reply in time'}), 504

    return jsonify(reply), 200


@app.route('/tasks', methods=['GET'])
def list_tasks():
    try:
        reply = rpc(QUEUE_MEDIA_REQUESTS, {'type': 'task_list'})
    except Exception as e:
        return jsonify({'error': str(e)}), 503

    if reply is None:
        return jsonify({'error': 'Media processor did not reply in time'}), 504

    return jsonify(reply), 200


@app.route('/tasks/<int:movie_id>', methods=['GET'])
def get_task(movie_id):
    if movie_id < 1:
        return jsonify({'error': 'movie_id must be at least 1'}), 400

    try:
        reply = rpc(QUEUE_MEDIA_REQUESTS, {
            'type': 'task_status',
            'movie_id': movie_id,
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 503

    if reply is None:
        return jsonify({'error': 'Media processor did not reply in time'}), 504
    if not reply.get('found'):
        return jsonify({'error': 'Task not found'}), 404

    return jsonify(reply['task']), 200


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8000)
