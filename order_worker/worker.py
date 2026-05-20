import json
import time
import pika
import psycopg2
from get_parameter import get_ssm_parameter

# --- Configuración Dinámica ---
RABBIT_IP = get_ssm_parameter("/message-queue/dev/rabbitmq/public_ip", "localhost")
DB_IP = get_ssm_parameter("/message-queue/dev/postgres/public_ip", "localhost")
QUEUE_NAME = "iot_orders"

def update_task_status(task_id, status):
    try:
        conn = psycopg2.connect(host=DB_IP, database="mydb", user="admin", password="password123")
        cur = conn.cursor()
        cur.execute("UPDATE tasks SET status = %s WHERE task_id = %s", (status, task_id))
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        print(f"[ERROR] No se pudo actualizar DB: {e}")

def process_order(ch, method, properties, body):
    message = json.loads(body)
    task_id = message.get("task_id")
    
    print(f"[Worker] Procesando: {task_id}...")
    time.sleep(5)  # Simulación de trabajo pesado
    
    # Actualizar a COMPLETED en Postgres
    update_task_status(task_id, "COMPLETED")
    
    print(f"[Worker] Finalizado: {task_id}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

def main():
    credentials = pika.PlainCredentials("admin", "password123")
    
    while True:
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBIT_IP, credentials=credentials)
            )
            break
        except Exception:
            print("[Worker] Esperando RabbitMQ...")
            time.sleep(5)

    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=QUEUE_NAME, on_message_callback=process_order)

    print(f"[*] Worker escuchando en {QUEUE_NAME}. Ctrl+C para salir.")
    channel.start_consuming()

if __name__ == "__main__":
    main()