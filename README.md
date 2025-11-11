# Pipeline de Coleta de Dados - Ponderada 2

Este projeto implementa uma pipeline completa de coleta de dados que:
1. Coleta dados via MQTT
2. Publica mensagens no RabbitMQ (fila grupo3)
3. Consome mensagens do RabbitMQ
4. Persiste dados no PostgreSQL (Supabase)

## Estrutura do Projeto

```
ponderada2-joao-aidar/
├── src/
│   ├── mqtt_collector.py      # Coletor MQTT que publica no RabbitMQ
│   ├── rabbitmq_consumer.py   # Consumidor RabbitMQ que insere no PostgreSQL
│   └── database.py            # Funções de conexão e schema do banco
├── .env.example               # Template de variáveis de ambiente
├── requirements.txt           # Dependências Python
└── README.md                  # Este arquivo
```

## Pré-requisitos

- Python 3.8 ou superior
- Conta no Supabase com projeto criado
- Acesso ao broker MQTT
- Acesso ao RabbitMQ (10.8.8.10:5672)

## Instalação

1. Clone o repositório:
```bash
git clone <url-do-repositorio>
cd ponderada2-joao-aidar
```

2. Crie e ative um ambiente virtual (recomendado):
```bash
python -m venv venv
# Windows
venv\Scripts\activate
# Linux/Mac
source venv/bin/activate
```

3. Instale as dependências:
```bash
pip install -r requirements.txt
```

4. Configure as variáveis de ambiente:
```bash
# Copie o arquivo de exemplo
cp .env.example .env

# Edite o arquivo .env com suas credenciais
# Especialmente as configurações do Supabase
```

## Configuração

### Variáveis de Ambiente

Edite o arquivo `.env` com suas configurações:

#### MQTT
- `MQTT_BROKER`: Endereço do broker MQTT
- `MQTT_PORT`: Porta do broker MQTT (padrão: 1883)
- `MQTT_TOPIC`: Tópico MQTT para subscrever
- `MQTT_USERNAME`: Usuário MQTT (opcional)
- `MQTT_PASSWORD`: Senha MQTT (opcional)

#### RabbitMQ
- `RABBITMQ_HOST`: Host do RabbitMQ (padrão: 10.8.8.10)
- `RABBITMQ_PORT`: Porta do RabbitMQ (padrão: 5672)
- `RABBITMQ_USER`: Usuário do RabbitMQ (padrão: admin)
- `RABBITMQ_PASS`: Senha do RabbitMQ (padrão: admin)
- `RABBITMQ_QUEUE`: Nome da fila (padrão: grupo3)
- `RABBITMQ_EXCHANGE`: Exchange do RabbitMQ (opcional)

#### Supabase (PostgreSQL)
- `SUPABASE_DB_HOST`: Host do banco (ex: db.xxxxx.supabase.co)
- `SUPABASE_DB_PORT`: Porta do banco (padrão: 5432)
- `SUPABASE_DB_NAME`: Nome do banco (geralmente: postgres)
- `SUPABASE_DB_USER`: Usuário do banco
- `SUPABASE_DB_PASSWORD`: Senha do banco

### Obter Credenciais do Supabase

1. Acesse o [Supabase](https://supabase.com)
2. Entre no seu projeto
3. Vá em Settings > Database
4. Copie as informações de conexão:
   - Host
   - Database name
   - Port
   - User
   - Password

## Como Usar

### 1. Executar o Consumidor RabbitMQ

O consumidor deve ser executado primeiro para garantir que a tabela seja criada e esteja pronto para receber dados:

```bash
python src/rabbitmq_consumer.py
```

Este script:
- Cria a tabela `telemetry` no PostgreSQL (se não existir)
- Conecta ao RabbitMQ na fila `grupo3`
- Aguarda mensagens e as insere no banco de dados

### 2. Executar o Coletor MQTT

Em outro terminal, execute o coletor:

```bash
python src/mqtt_collector.py
```

Este script:
- Conecta ao broker MQTT
- Subscreve ao tópico configurado
- Recebe mensagens e as publica no RabbitMQ

## Fluxo de Dados

```
MQTT Broker 
    ↓
mqtt_collector.py (coleta e publica)
    ↓
RabbitMQ (fila: grupo3)
    ↓
rabbitmq_consumer.py (consome e persiste)
    ↓
PostgreSQL (Supabase) - tabela: telemetry
```

## Estrutura da Tabela

A tabela `telemetry` possui a seguinte estrutura:

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| id | SERIAL | Chave primária |
| timestamp | TIMESTAMP | Timestamp do registro |
| sensor_id | VARCHAR(100) | Identificador do sensor |
| temperature | FLOAT | Temperatura (opcional) |
| humidity | FLOAT | Umidade (opcional) |
| pressure | FLOAT | Pressão (opcional) |
| data | JSONB | Dados adicionais em JSON |
| created_at | TIMESTAMP | Data de criação do registro |

## Formato de Dados

O sistema aceita mensagens JSON no seguinte formato:

```json
{
  "timestamp": "2025-11-11T15:30:00",
  "sensor_id": "sensor_001",
  "temperature": 25.5,
  "humidity": 60.0,
  "pressure": 1013.25,
  "dados_adicionais": "qualquer coisa"
}
```

Campos opcionais:
- `timestamp`: Se não fornecido, usa o timestamp atual
- `sensor_id`, `sensor`, `device_id`: Qualquer um desses campos será mapeado para `sensor_id`
- `temperature`, `temp`: Mapeados para `temperature`
- `humidity`, `hum`: Mapeados para `humidity`
- `pressure`, `pres`: Mapeados para `pressure`
- Outros campos: Armazenados no campo `data` (JSONB)

## Testando a Pipeline

### Teste 1: Publicar mensagem MQTT diretamente

Se você tiver acesso ao broker MQTT, pode publicar uma mensagem de teste:

```bash
# Usando mosquitto_pub (se instalado)
mosquitto_pub -h <MQTT_BROKER> -t telemetry/data -m '{"sensor_id":"test_001","temperature":23.5,"humidity":55.0}'
```

### Teste 2: Verificar dados no banco

Após processar mensagens, você pode verificar os dados inseridos no Supabase:

1. Acesse o Supabase Dashboard
2. Vá em Table Editor
3. Selecione a tabela `telemetry`
4. Verifique os registros inseridos

### Teste 3: Verificar logs

Ambos os scripts geram logs detalhados:
- Conexões estabelecidas
- Mensagens recebidas
- Mensagens publicadas
- Registros inseridos
- Erros (se houver)

## Monitoramento

Os scripts geram logs estruturados que mostram:
- ✅ Conexões estabelecidas
- 📥 Mensagens recebidas (MQTT)
- 📤 Mensagens publicadas (RabbitMQ)
- 💾 Registros inseridos (PostgreSQL)
- ❌ Erros e exceções

## Solução de Problemas

### Erro de conexão com RabbitMQ
- Verifique se o servidor 10.8.8.10:5672 está acessível
- Confirme as credenciais (admin/admin)
- Verifique se a fila `grupo3` existe

### Erro de conexão com Supabase
- Verifique as credenciais no arquivo `.env`
- Confirme que o host está correto (formato: db.xxxxx.supabase.co)
- Verifique se o banco está acessível (não bloqueado por firewall)

### Erro de conexão com MQTT
- Verifique o endereço e porta do broker
- Confirme as credenciais (se necessário)
- Verifique se o tópico está correto

### Mensagens não estão sendo processadas
- Verifique se o consumidor está rodando
- Confirme que ambos os scripts estão executando
- Verifique os logs para identificar erros

## Segurança

- ⚠️ **Nunca commite o arquivo `.env`** - ele contém credenciais sensíveis
- O arquivo `.env` está no `.gitignore`
- Use apenas o `.env.example` como template

## Autor

João Aidar - Ponderada 2

## Licença

Este projeto é parte de uma atividade acadêmica.

