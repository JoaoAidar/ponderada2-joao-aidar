"""
Módulo para gerenciamento de conexão e schema do banco de dados PostgreSQL (Supabase).
"""
import os
import psycopg2
from psycopg2.extras import RealDictCursor
from psycopg2 import sql
import logging
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_db_connection():
    """
    Cria e retorna uma conexão com o banco de dados PostgreSQL do Supabase.
    
    Returns:
        psycopg2.connection: Conexão com o banco de dados
    """
    try:
        conn = psycopg2.connect(
            host=os.getenv("SUPABASE_DB_HOST"),
            port=os.getenv("SUPABASE_DB_PORT", "5432"),
            database=os.getenv("SUPABASE_DB_NAME"),
            user=os.getenv("SUPABASE_DB_USER"),
            password=os.getenv("SUPABASE_DB_PASSWORD")
        )
        logger.info("Conexão com o banco de dados estabelecida com sucesso")
        return conn
    except Exception as e:
        logger.error(f"Erro ao conectar ao banco de dados: {e}")
        raise


def create_telemetry_table():
    """
    Cria a tabela telemetry no banco de dados se ela não existir.
    """
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        create_table_query = """
        CREATE TABLE IF NOT EXISTS telemetry (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP NOT NULL,
            sensor_id VARCHAR(100),
            temperature FLOAT,
            humidity FLOAT,
            pressure FLOAT,
            data JSONB,
            created_at TIMESTAMP DEFAULT NOW()
        );
        """
        
        cursor.execute(create_table_query)
        conn.commit()
        
        # Criar índice no timestamp para consultas mais rápidas
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_telemetry_timestamp 
            ON telemetry(timestamp);
        """)
        
        # Criar índice no sensor_id para consultas por sensor
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_telemetry_sensor_id 
            ON telemetry(sensor_id);
        """)
        
        conn.commit()
        cursor.close()
        logger.info("Tabela 'telemetry' criada/verificada com sucesso")
        
    except Exception as e:
        logger.error(f"Erro ao criar tabela telemetry: {e}")
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()


def insert_telemetry(data):
    """
    Insere um registro de telemetria no banco de dados.
    
    Args:
        data (dict): Dicionário com os dados de telemetria contendo:
            - timestamp: timestamp do registro
            - sensor_id: identificador do sensor
            - temperature: temperatura (opcional)
            - humidity: umidade (opcional)
            - pressure: pressão (opcional)
            - data: dados adicionais em formato JSON (opcional)
    
    Returns:
        int: ID do registro inserido
    """
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        insert_query = """
        INSERT INTO telemetry (timestamp, sensor_id, temperature, humidity, pressure, data)
        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
        RETURNING id;
        """
        
        cursor.execute(
            insert_query,
            (
                data.get("timestamp"),
                data.get("sensor_id"),
                data.get("temperature"),
                data.get("humidity"),
                data.get("pressure"),
                data.get("data")
            )
        )
        
        record_id = cursor.fetchone()[0]
        conn.commit()
        cursor.close()
        
        logger.info(f"Registro inserido com sucesso. ID: {record_id}")
        return record_id
        
    except Exception as e:
        logger.error(f"Erro ao inserir registro: {e}")
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()

