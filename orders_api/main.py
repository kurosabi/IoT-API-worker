import uuid
import json
import pika
import psycopg2
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from get_parameter import get_ssm_parameter

app = FastAPI(title="Async Orders API - Prod")

# --- Configuración Dinámica vía SSM ---
RABBIT_IP = get_ssm_parameter("/message-queue/dev/rabbitmq/public_ip", "localhost")
DB_IP = get_ssm_parameter("/message-queue/dev/postgres/public_ip", "localhost")
QUEUE_NAME = "iot_orders"

class OrderRequest(BaseModel):
    product_name: str
    quantity: int

def get_db_conn():
    return psycopg2.connect(
        host=DB_IP,
        database="mydb",
        user="admin",
        password="password123"
    )

def publish_to_rabbitmq(message: dict):
    credentials = pika.PlainCredentials("admin", "password123")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBIT_IP, credentials=credentials)
    )
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    channel.basic_publish(
        exchange="",
        routing_key=QUEUE_NAME,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2),
    )
    connection.close()

@app.get("/health")
def health():
    return {"status": "healthy"}

@app.post("/orders", status_code=202)
def create_order(order: OrderRequest):
    task_id = str(uuid.uuid4())
    
    # 1. Registrar en PostgreSQL
    try:
        conn = get_db_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO tasks (task_id, status) VALUES (%s, %s)",
            (task_id, "PENDING")
        )
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"DB Error: {str(e)}")

    # 2. Enviar a la cola
    message = {
        "task_id": task_id,
        "product_name": order.product_name,
        "quantity": order.quantity,
    }
    publish_to_rabbitmq(message)

    return {"task_id": task_id, "status": "PENDING"}

@app.get("/tasks/{task_id}")
def get_task(task_id: str):
    conn = get_db_conn()
    cur = conn.cursor()
    cur.execute("SELECT status FROM tasks WHERE task_id = %s", (task_id,))
    result = cur.fetchone()
    cur.close()
    conn.close()
    
    if not result:
        raise HTTPException(status_code=404, detail="Task not found")
    
    return {"task_id": task_id, "status": result[0]}