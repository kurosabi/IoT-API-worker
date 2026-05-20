import boto3
from botocore.exceptions import ClientError

def get_ssm_parameter(name: str, default: str = None) -> str:
    """
    Consulta un parámetro del Parameter Store de AWS.
    """
    # Usamos la región por defecto del Learner Lab
    client = boto3.client("ssm", region_name="us-east-1")
    try:
        response = client.get_parameter(Name=name)
        return response["Parameter"]["Value"]
    except ClientError as e:
        if e.response["Error"]["Code"] == "ParameterNotFound":
            print(f"[WARN] Parámetro '{name}' no encontrado. Usando default: '{default}'")
            return default
        raise

if __name__ == "__main__":
    # Nombres de parámetros sincronizados con main.tf
    rabbitmq_ip = get_ssm_parameter(name="/message-queue/dev/rabbitmq/public_ip", default="localhost")
    postgres_ip = get_ssm_parameter(name="/message-queue/dev/postgres/public_ip", default="localhost")
    
    print(f"--- Configuración Detectada ---")
    print(f"RabbitMQ: {rabbitmq_ip}")
    print(f"Postgres: {postgres_ip}")



