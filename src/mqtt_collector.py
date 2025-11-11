"""
Coletor MQTT que recebe mensagens de um tópico MQTT e publica no RabbitMQ.
"""
import os
import json
import logging
import pika
import paho.mqtt.client as mqtt
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class MQTTCollector:
    """Classe para coletar dados do MQTT e publicar no RabbitMQ."""
    
    def __init__(self):
        """Inicializa o coletor com as configurações do ambiente."""
        # Configurações MQTT
        self.mqtt_broker = os.getenv("MQTT_BROKER")
        self.mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
        self.mqtt_topic = os.getenv("MQTT_TOPIC")
        self.mqtt_username = os.getenv("MQTT_USERNAME", "")
        self.mqtt_password = os.getenv("MQTT_PASSWORD", "")
        
        # Configurações RabbitMQ
        self.rabbitmq_host = os.getenv("RABBITMQ_HOST", "10.8.8.10")
        self.rabbitmq_port = int(os.getenv("RABBITMQ_PORT", "5672"))
        self.rabbitmq_user = os.getenv("RABBITMQ_USER", "admin")
        self.rabbitmq_pass = os.getenv("RABBITMQ_PASS", "admin")
        self.rabbitmq_queue = os.getenv("RABBITMQ_QUEUE", "grupo3")
        self.rabbitmq_exchange = os.getenv("RABBITMQ_EXCHANGE", "")
        
        # Cliente MQTT
        self.mqtt_client = None
        
        # Conexão RabbitMQ
        self.rabbitmq_connection = None
        self.rabbitmq_channel = None
        
    def setup_rabbitmq(self):
        """Configura a conexão e o canal do RabbitMQ."""
        try:
            credentials = pika.PlainCredentials(self.rabbitmq_user, self.rabbitmq_pass)
            parameters = pika.ConnectionParameters(
                host=self.rabbitmq_host,
                port=self.rabbitmq_port,
                credentials=credentials
            )
            
            self.rabbitmq_connection = pika.BlockingConnection(parameters)
            self.rabbitmq_channel = self.rabbitmq_connection.channel()
            
            # Declarar a fila como durável
            self.rabbitmq_channel.queue_declare(queue=self.rabbitmq_queue, durable=True)
            
            # Se houver exchange configurado, declará-lo
            if self.rabbitmq_exchange:
                self.rabbitmq_channel.exchange_declare(
                    exchange=self.rabbitmq_exchange,
                    exchange_type='direct',
                    durable=True
                )
                # Fazer bind da fila ao exchange
                self.rabbitmq_channel.queue_bind(
                    exchange=self.rabbitmq_exchange,
                    queue=self.rabbitmq_queue
                )
            
            logger.info(f"Conexão com RabbitMQ estabelecida. Fila: {self.rabbitmq_queue}")
            
        except Exception as e:
            logger.error(f"Erro ao conectar ao RabbitMQ: {e}")
            raise
    
    def on_mqtt_connect(self, client, userdata, flags, rc):
        """Callback chamado quando conecta ao broker MQTT."""
        if rc == 0:
            logger.info(f"Conectado ao broker MQTT: {self.mqtt_broker}:{self.mqtt_port}")
            logger.info(f"Subscrevendo ao tópico: {self.mqtt_topic}")
            client.subscribe(self.mqtt_topic)
        else:
            logger.error(f"Falha ao conectar ao MQTT. Código: {rc}")
    
    def on_mqtt_message(self, client, userdata, msg):
        """Callback chamado quando recebe uma mensagem MQTT."""
        try:
            payload = msg.payload.decode('utf-8')
            logger.info(f"Mensagem recebida do MQTT - Tópico: {msg.topic}, Payload: {payload}")
            
            # Tentar parsear como JSON
            try:
                data = json.loads(payload)
            except json.JSONDecodeError:
                # Se não for JSON, criar estrutura genérica
                data = {
                    "raw_message": payload,
                    "topic": msg.topic,
                    "timestamp": datetime.now().isoformat()
                }
            
            # Adicionar timestamp se não existir
            if "timestamp" not in data:
                data["timestamp"] = datetime.now().isoformat()
            
            # Publicar no RabbitMQ
            self.publish_to_rabbitmq(data)
            
        except Exception as e:
            logger.error(f"Erro ao processar mensagem MQTT: {e}")
    
    def publish_to_rabbitmq(self, data):
        """Publica uma mensagem no RabbitMQ."""
        try:
            message = json.dumps(data)
            
            properties = pika.BasicProperties(
                delivery_mode=2,  # Torna a mensagem persistente
            )
            
            if self.rabbitmq_exchange:
                self.rabbitmq_channel.basic_publish(
                    exchange=self.rabbitmq_exchange,
                    routing_key=self.rabbitmq_queue,
                    body=message,
                    properties=properties
                )
            else:
                self.rabbitmq_channel.basic_publish(
                    exchange='',
                    routing_key=self.rabbitmq_queue,
                    body=message,
                    properties=properties
                )
            
            logger.info(f"Mensagem publicada no RabbitMQ (fila: {self.rabbitmq_queue})")
            
        except Exception as e:
            logger.error(f"Erro ao publicar no RabbitMQ: {e}")
            raise
    
    def setup_mqtt(self):
        """Configura o cliente MQTT."""
        try:
            self.mqtt_client = mqtt.Client()
            
            # Configurar autenticação se fornecida
            if self.mqtt_username and self.mqtt_password:
                self.mqtt_client.username_pw_set(self.mqtt_username, self.mqtt_password)
            
            # Configurar callbacks
            self.mqtt_client.on_connect = self.on_mqtt_connect
            self.mqtt_client.on_message = self.on_mqtt_message
            
            # Conectar ao broker
            self.mqtt_client.connect(self.mqtt_broker, self.mqtt_port, 60)
            
        except Exception as e:
            logger.error(f"Erro ao configurar cliente MQTT: {e}")
            raise
    
    def start(self):
        """Inicia o coletor."""
        try:
            logger.info("Iniciando coletor MQTT...")
            self.setup_rabbitmq()
            self.setup_mqtt()
            
            logger.info("Coletor MQTT iniciado. Aguardando mensagens...")
            self.mqtt_client.loop_forever()
            
        except KeyboardInterrupt:
            logger.info("Interrupção recebida. Encerrando coletor...")
            self.stop()
        except Exception as e:
            logger.error(f"Erro ao iniciar coletor: {e}")
            self.stop()
            raise
    
    def stop(self):
        """Para o coletor e fecha as conexões."""
        try:
            if self.mqtt_client:
                self.mqtt_client.disconnect()
                logger.info("Cliente MQTT desconectado")
            
            if self.rabbitmq_connection and not self.rabbitmq_connection.is_closed:
                self.rabbitmq_connection.close()
                logger.info("Conexão RabbitMQ fechada")
                
        except Exception as e:
            logger.error(f"Erro ao encerrar coletor: {e}")


if __name__ == "__main__":
    collector = MQTTCollector()
    collector.start()

