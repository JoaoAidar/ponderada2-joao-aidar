"""
Consumidor RabbitMQ que lê mensagens da fila e insere no PostgreSQL (Supabase).
"""
import os
import json
import logging
import pika
from datetime import datetime
from dotenv import load_dotenv
from database import insert_telemetry, create_telemetry_table

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class RabbitMQConsumer:
    """Classe para consumir mensagens do RabbitMQ e inserir no PostgreSQL."""
    
    def __init__(self):
        """Inicializa o consumidor com as configurações do ambiente."""
        # Configurações RabbitMQ
        self.rabbitmq_host = os.getenv("RABBITMQ_HOST", "10.8.8.10")
        self.rabbitmq_port = int(os.getenv("RABBITMQ_PORT", "5672"))
        self.rabbitmq_user = os.getenv("RABBITMQ_USER", "admin")
        self.rabbitmq_pass = os.getenv("RABBITMQ_PASS", "admin")
        self.rabbitmq_queue = os.getenv("RABBITMQ_QUEUE", "grupo3")
        
        # Conexão RabbitMQ
        self.connection = None
        self.channel = None
    
    def connect(self):
        """Estabelece conexão com o RabbitMQ."""
        try:
            credentials = pika.PlainCredentials(self.rabbitmq_user, self.rabbitmq_pass)
            parameters = pika.ConnectionParameters(
                host=self.rabbitmq_host,
                port=self.rabbitmq_port,
                credentials=credentials
            )
            
            self.connection = pika.BlockingConnection(parameters)
            self.channel = self.connection.channel()
            
            # Declarar a fila como durável
            self.channel.queue_declare(queue=self.rabbitmq_queue, durable=True)
            
            # Configurar QoS para processar uma mensagem por vez
            self.channel.basic_qos(prefetch_count=1)
            
            logger.info(f"Conectado ao RabbitMQ. Host: {self.rabbitmq_host}:{self.rabbitmq_port}")
            logger.info(f"Aguardando mensagens na fila: {self.rabbitmq_queue}")
            
        except Exception as e:
            logger.error(f"Erro ao conectar ao RabbitMQ: {e}")
            raise
    
    def parse_message(self, body):
        """
        Parseia a mensagem recebida e retorna um dicionário formatado para inserção.
        
        Args:
            body (bytes): Corpo da mensagem em bytes
            
        Returns:
            dict: Dicionário formatado para inserção no banco
        """
        try:
            message_str = body.decode('utf-8')
            data = json.loads(message_str)
            
            # Estrutura padrão para a tabela telemetry
            telemetry_data = {
                "timestamp": None,
                "sensor_id": None,
                "temperature": None,
                "humidity": None,
                "pressure": None,
                "data": None
            }
            
            # Mapear campos conhecidos
            if "timestamp" in data:
                # Tentar converter string para datetime
                if isinstance(data["timestamp"], str):
                    try:
                        telemetry_data["timestamp"] = datetime.fromisoformat(
                            data["timestamp"].replace('Z', '+00:00')
                        )
                    except:
                        telemetry_data["timestamp"] = datetime.now()
                else:
                    telemetry_data["timestamp"] = data["timestamp"]
            else:
                telemetry_data["timestamp"] = datetime.now()
            
            # Mapear campos opcionais
            telemetry_data["sensor_id"] = data.get("sensor_id") or data.get("sensor") or data.get("device_id")
            telemetry_data["temperature"] = data.get("temperature") or data.get("temp")
            telemetry_data["humidity"] = data.get("humidity") or data.get("hum")
            telemetry_data["pressure"] = data.get("pressure") or data.get("pres")
            
            # Armazenar dados adicionais em JSONB
            additional_data = {k: v for k, v in data.items() 
                             if k not in ["timestamp", "sensor_id", "sensor", "device_id",
                                         "temperature", "temp", "humidity", "hum", 
                                         "pressure", "pres"]}
            if additional_data:
                telemetry_data["data"] = json.dumps(additional_data)
            
            return telemetry_data
            
        except json.JSONDecodeError as e:
            logger.error(f"Erro ao decodificar JSON: {e}")
            # Retornar estrutura genérica com a mensagem raw
            return {
                "timestamp": datetime.now(),
                "sensor_id": "unknown",
                "temperature": None,
                "humidity": None,
                "pressure": None,
                "data": json.dumps({"raw_message": body.decode('utf-8', errors='ignore')})
            }
        except Exception as e:
            logger.error(f"Erro ao parsear mensagem: {e}")
            raise
    
    def callback(self, ch, method, properties, body):
        """
        Callback chamado quando uma mensagem é recebida da fila.
        
        Args:
            ch: Canal do RabbitMQ
            method: Método de entrega
            properties: Propriedades da mensagem
            body: Corpo da mensagem
        """
        try:
            logger.info(f"Mensagem recebida da fila. Tamanho: {len(body)} bytes")
            
            # Parsear mensagem
            telemetry_data = self.parse_message(body)
            
            # Inserir no banco de dados
            record_id = insert_telemetry(telemetry_data)
            
            logger.info(f"Registro inserido no banco com sucesso. ID: {record_id}")
            
            # Confirmar processamento da mensagem
            ch.basic_ack(delivery_tag=method.delivery_tag)
            
        except Exception as e:
            logger.error(f"Erro ao processar mensagem: {e}")
            # Rejeitar mensagem e não reenfileirar (pode ser configurado para reenfileirar)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    
    def start(self):
        """Inicia o consumidor."""
        try:
            logger.info("Iniciando consumidor RabbitMQ...")
            
            # Garantir que a tabela existe
            create_telemetry_table()
            logger.info("Tabela 'telemetry' verificada/criada")
            
            # Conectar ao RabbitMQ
            self.connect()
            
            # Configurar callback
            self.channel.basic_consume(
                queue=self.rabbitmq_queue,
                on_message_callback=self.callback
            )
            
            logger.info("Consumidor iniciado. Aguardando mensagens...")
            logger.info("Pressione CTRL+C para parar")
            
            # Iniciar consumo
            self.channel.start_consuming()
            
        except KeyboardInterrupt:
            logger.info("Interrupção recebida. Encerrando consumidor...")
            self.stop()
        except Exception as e:
            logger.error(f"Erro ao iniciar consumidor: {e}")
            self.stop()
            raise
    
    def stop(self):
        """Para o consumidor e fecha a conexão."""
        try:
            if self.channel and self.channel.is_open:
                self.channel.stop_consuming()
                logger.info("Consumo de mensagens parado")
            
            if self.connection and not self.connection.is_closed:
                self.connection.close()
                logger.info("Conexão RabbitMQ fechada")
                
        except Exception as e:
            logger.error(f"Erro ao encerrar consumidor: {e}")


if __name__ == "__main__":
    consumer = RabbitMQConsumer()
    consumer.start()

