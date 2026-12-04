import asyncio
import os
import sys

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(BASE_DIR, "media-processor"))

os.environ.setdefault(
    "DB_PATH",
    os.path.join(BASE_DIR, "media-processor", "transcoding_tasks.db"),
)

import db
import logic

from asyncapi_python.contrib.wire.amqp import AmqpWire
from generated_media_processor.application import Application
from generated_media_processor.messages.json import (
    ErrorPayload,
    MediaErrorReply,
    Status,
    TaskListQuery,
    TaskListReply,
    TaskListReplyPayload,
    TaskStatusQuery,
    TaskStatusReply,
    TaskStatusReplyPayload,
    TaskSummary,
    TranscodeCommand,
    TranscodeResultEvent,
    TranscodeResultPayload,
)

AMQP_URL = os.getenv(
    "AMQP_URL",
    "amqp://rabbit:rabbit42@localhost:5672/",
)


def task_summary(row):
    return TaskSummary(
        movie_id=row["id"],
        title=row["title"],
        duration=row["duration"],
        resolution=row["resolution"],
        codec=row["codec"],
        output_resolutions=logic.RESOLUTIONS.get(row["resolution"], []),
    )


async def main():
    db.init_db()

    wire = AmqpWire(AMQP_URL)
    app = Application(wire)

    @app.consumer.receive_transcode_command
    async def handle_transcode(message: TranscodeCommand):
        payload = message.root

        print(f"\nTask accepted: '{payload.title}'")
        print(
            f"Parameters: resolution {payload.resolution}, "
            f"codec {payload.codec}, duration {payload.duration}"
        )

        result = logic.process_video_task(payload.model_dump())

        if result["status"] == "COMPLETED":
            print(
                f"Task completed: movie #{result['movie_id']} -> "
                f"{', '.join(result['output_resolutions'])}"
            )
        else:
            print(
                f"Task rejected for '{result.get('title', 'Unknown')}': "
                f"{result.get('error_reason')}"
            )

        event = TranscodeResultEvent(
            root=TranscodeResultPayload(
                movie_id=result["movie_id"],
                title=result["title"],
                duration=result["duration"],
                resolution=result["resolution"],
                status=Status(result["status"]),
                error_reason=result["error_reason"],
                codec=result["codec"],
                output_resolutions=result["output_resolutions"],
            )
        )

        await app.producer.send_transcode_result(event)

    async def handle_query(message):
        if isinstance(message, TaskListQuery):
            return TaskListReply(
                root=TaskListReplyPayload(
                    tasks=[task_summary(row) for row in db.list_tasks()]
                )
            )

        if isinstance(message, TaskStatusQuery):
            row = db.get_task_by_movie_id(message.root.movie_id)

            if row is None:
                return TaskStatusReply(
                    root=TaskStatusReplyPayload(found=False, task=None)
                )

            return TaskStatusReply(
                root=TaskStatusReplyPayload(
                    found=True,
                    task=task_summary(row),
                )
            )

        return MediaErrorReply(
            root=ErrorPayload(error=f"Unsupported query: {type(message).__name__}")
        )

    app.consumer.receive_task_list_query(handle_query)

    started = []

    for endpoint in (
        app.consumer.receive_transcode_command,
        app.producer.send_transcode_result,
        app.consumer.receive_task_list_query,
    ):
        await endpoint.start()
        started.append(endpoint)

    print("Service started. Waiting for transcode tasks and media requests...")

    try:
        await asyncio.Event().wait()
    finally:
        for endpoint in reversed(started):
            await endpoint.stop()


if __name__ == "__main__":
    asyncio.run(main())
