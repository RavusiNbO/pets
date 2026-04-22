import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import ollama
import pika

RABBIT_HOST = os.getenv("RABBIT_HOST", "rabbitmq")
RABBIT_PORT = int(os.getenv("RABBIT_PORT", "5672"))
RABBIT_QUEUE = os.getenv("RABBIT_QUEUE", "comments")

OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "qwen2.5:7b-instruct")

OUTPUT_PATH = Path(os.getenv("OUTPUT_PATH", "/data/classified_reviews.jsonl"))


def build_prompt(review: dict[str, Any]) -> str:
    return f"""
Ты классификатор банковских отзывов.
Нужно вернуть только JSON без markdown и без пояснений.

Схема ответа:
{{
  "sentiment": "positive" | "negative",
  "justification": "justified" | "unjustified",
  "reason": "краткое объяснение до 200 символов"
}}

Правила:
- sentiment = positive, если отзыв в целом хвалит банк; иначе negative.
- justification = justified, если в тексте есть конкретные факты/детали/события.
- justification = unjustified, если это только эмоции/оценки без конкретики.
- Если сомневаешься, выбирай наиболее вероятный класс.

Отзыв:
id: {review.get("id")}
title: {review.get("title", "")}
text: {review.get("text", "")}
grade: {review.get("grade")}
date: {review.get("date", "")}
user_name: {review.get("user_name", "")}
""".strip()


def classify_review(client: ollama.Client, review: dict[str, Any]) -> dict[str, str]:
    response = client.chat(
        model=OLLAMA_MODEL,
        format="json",
        options={"temperature": 0},
        messages=[
            {"role": "system", "content": "Отвечай строго валидным JSON объектом."},
            {"role": "user", "content": build_prompt(review)},
        ],
    )
    content = response["message"]["content"]
    parsed = json.loads(content)

    sentiment = parsed.get("sentiment", "negative")
    if sentiment not in {"positive", "negative"}:
        sentiment = "negative"

    justification = parsed.get("justification", "unjustified")
    if justification not in {"justified", "unjustified"}:
        justification = "unjustified"

    reason = str(parsed.get("reason", "")).strip()
    return {
        "sentiment": sentiment,
        "justification": justification,
        "reason": reason[:200],
    }


def persist_results(items: list[dict[str, Any]]) -> None:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT_PATH.open("a", encoding="utf-8") as file:
        for item in items:
            file.write(json.dumps(item, ensure_ascii=False) + "\n")


def on_message(channel: pika.channel.Channel, method: Any, properties: Any, body: bytes) -> None:
    try:
        payload = json.loads(body.decode("utf-8"))
        if not isinstance(payload, list):
            raise ValueError("Message payload must be a JSON list")

        client = ollama.Client(host=OLLAMA_HOST)
        classified_items: list[dict[str, Any]] = []

        for review in payload:
            if not isinstance(review, dict):
                continue
            llm_result = classify_review(client, review)
            classified_items.append(
                {
                    **review,
                    **llm_result,
                    "classified_at": datetime.now(timezone.utc).isoformat(),
                }
            )

        if classified_items:
            persist_results(classified_items)

        channel.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as exc:
        print(f"Failed to process message: {exc}")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def main() -> None:
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT)
    )
    channel = connection.channel()
    channel.queue_declare(queue=RABBIT_QUEUE, durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=RABBIT_QUEUE, on_message_callback=on_message)

    print(
        f"Backend started. Waiting messages from '{RABBIT_QUEUE}'. "
        f"Using model '{OLLAMA_MODEL}' via {OLLAMA_HOST}"
    )
    channel.start_consuming()


if __name__ == "__main__":
    main()
