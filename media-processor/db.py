import os
import sqlite3

from opentelemetry.instrumentation.sqlite3 import SQLite3Instrumentor
SQLite3Instrumentor().instrument()

DB_PATH = os.getenv("DB_PATH", "transcoding_tasks.db")


def get_connection():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row

    return conn


def init_db():
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                duration INTEGER NOT NULL,
                resolution TEXT NOT NULL,
                codec TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        conn.commit()

    print("[DB] Success")


def add_task(title: str, duration: int, resolution: str, codec: str) -> int:
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO tasks (title, duration, resolution, codec)
            VALUES (?, ?, ?, ?)
        """, (title, duration, resolution, codec))
        conn.commit()
        return cursor.lastrowid


def get_task_by_movie_id(movie_id: int):
    with get_connection() as conn:
        cursor = conn.cursor()
        return cursor.execute(
            "SELECT * FROM tasks WHERE id = ?",
            (movie_id,),
        ).fetchone()


def list_tasks():
    with get_connection() as conn:
        cursor = conn.cursor()
        return cursor.execute("SELECT * FROM tasks ORDER BY id").fetchall()
