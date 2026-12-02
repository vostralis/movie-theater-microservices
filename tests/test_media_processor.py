from conftest import IN_QUEUE, OUT_QUEUE


def test_successful_1080p_transcoding(client, make_movie):
    movie = make_movie()

    client.send_message(IN_QUEUE, movie)
    response = client.receive_message(OUT_QUEUE)

    assert response["movie_id"] > 0
    assert response["status"] == "COMPLETED"
    assert response["error_reason"] is None
    assert response["codec"] == "h264"
    assert response["output_resolutions"] == ["1080p", "720p", "480p"]


def test_below_480p_is_rejected(client, make_movie):
    movie = make_movie(resolution="360p")

    client.send_message(IN_QUEUE, movie)
    response = client.receive_message(OUT_QUEUE)

    assert response["movie_id"] is None
    assert response["status"] == "REJECTED"
    assert "360p" in response["error_reason"]
    assert "480p" in response["error_reason"]
    assert response["output_resolutions"] == []


def test_unsupported_codec_is_rejected(client, make_movie):
    movie = make_movie(codec="mpeg2")

    client.send_message(IN_QUEUE, movie)
    response = client.receive_message(OUT_QUEUE)

    assert response["movie_id"] is None
    assert response["status"] == "REJECTED"
    assert "mpeg2" in response["error_reason"]
    assert "codec" in response["error_reason"].lower()
    assert response["output_resolutions"] == []


def test_successful_4k_transcoding(client, make_movie):
    movie = make_movie(resolution="4K")

    client.send_message(IN_QUEUE, movie)
    response = client.receive_message(OUT_QUEUE)

    assert response["movie_id"] > 0
    assert response["status"] == "COMPLETED"
    assert response["error_reason"] is None
    assert response["codec"] == "h264"
    assert response["output_resolutions"] == ["4K", "1080p", "720p", "480p"]


def test_non_positive_duration_is_rejected(client, make_movie):
    movie = make_movie(duration=0)

    client.send_message(IN_QUEUE, movie)
    response = client.receive_message(OUT_QUEUE)

    assert response["movie_id"] is None
    assert response["status"] == "REJECTED"
    assert "duration" in response["error_reason"].lower()
    assert response["output_resolutions"] == []
