import pika
import json
import time
import os
import sys

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "user")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "pass")

credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)

connection = None
for intento in range(10):
    try:
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST, credentials=credentials)
        )
        print("[✔] Worker conectado a RabbitMQ")
        break
    except pika.exceptions.AMQPConnectionError:
        print(f"[!] Worker no pudo conectar (intento {intento+1}/10), reintentando...")
        time.sleep(5)
else:
    print("[✖] Worker no logró conectarse a RabbitMQ después de varios intentos")
    sys.exit(1)

channel = connection.channel()

exchange_name = 'tareas_directas'
channel.exchange_declare(exchange=exchange_name, exchange_type='direct', durable=True)

nivel_worker = os.getenv("NIVEL_TAREA", "media")

result = channel.queue_declare(queue='', durable=True, exclusive=True)
queue_name = result.method.queue
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key=nivel_worker)

channel.basic_qos(prefetch_count=1)

def callback(ch, method, properties, body):
    tarea = json.loads(body)
    print(f"[>] Worker ({nivel_worker}) recibió tarea: {tarea}")
    time.sleep(tarea["complejidad"])
    print(f"[✔] Worker ({nivel_worker}) completó tarea {tarea['id']}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

channel.basic_consume(queue=queue_name, on_message_callback=callback)

print(f"[*] Esperando tareas de nivel '{nivel_worker}'...")
channel.start_consuming()
