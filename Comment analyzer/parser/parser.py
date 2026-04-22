import requests
import sys
import time
import pika
import json

if (len(sys.argv) != 2):
    raise Exception("Usage: python parser.py <bank>")
bank = sys.argv[1]

commentsURL = "https://www.banki.ru/services/responses/list/ajax/"
broker_host = "rabbitmq"
broker_port = 5672
queue_name = "comments"

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host=broker_host, port=broker_port)
)
channel = connection.channel()
channel.queue_declare(queue=queue_name, durable=True)


i = 1



while True:
    params = {
        "page" : i,
        "is_countable" : "on",
        "bank" : bank
    }

    info = []


    response = requests.get(commentsURL, params=params, timeout=20)
    response.raise_for_status()

    data = response.json()
    if data["data"] == []:
        break

    for item in data["data"]:
        info.append({
            "id" : item["id"],
            "title" : item["title"],
            "text" : item["text"],
            "grade" : item["grade"],
            "date" : item["dateCreate"],
            "user_name" : item["userName"],
        })

    channel.basic_publish(
        exchange="",
        routing_key=queue_name,
        body=json.dumps(info, ensure_ascii=False),
        properties=pika.BasicProperties(delivery_mode=2),
    )
        
    time.sleep(0.1)
    


    i += 1

connection.close()

