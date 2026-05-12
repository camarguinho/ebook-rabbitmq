[← Capítulo anterior](01-introducao.md) | [Próximo capítulo →](03-tipos-de-exchanges.md)

---

# Capítulo 2 — Conceitos Fundamentais

---

## Visão Geral do Fluxo de Mensagens

Para dominar o RabbitMQ é essencial entender o ciclo de vida completo de uma mensagem — desde a publicação pelo producer até o processamento pelo consumer e o envio do acknowledgement.

```text
   ┌─────────────────────────────────────────────────────────────────────┐
   │              FLUXO COMPLETO DE UMA MENSAGEM                         │
   │                                                                     │
   │  1. PUBLICAÇÃO                                                      │
   │  ┌──────────┐   channel.basicPublish(exchange, routingKey, ...)     │
   │  │ Producer │ ──────────────────────────────────────────────────►   │
   │  └──────────┘                                                  │    │
   │                                                                ▼    │
   │  2. ROTEAMENTO                                                      │
   │                          ┌────────────────────┐                    │
   │                          │   Exchange         │                    │
   │                          │                    │                    │
   │                          │ Direct / Topic /   │                    │
   │                          │ Fanout / Headers   │                    │
   │                          └─────┬──────────────┘                    │
   │                                │ binding (routing key)             │
   │                    ┌───────────┼───────────┐                       │
   │                    ▼           ▼           ▼                       │
   │  3. ARMAZENAMENTO                                                   │
   │               ┌────────┐ ┌────────┐ ┌────────┐                    │
   │               │ Queue1 │ │ Queue2 │ │ Queue3 │                    │
   │               └───┬────┘ └────────┘ └───┬────┘                    │
   │                   │                     │                          │
   │  4. ENTREGA (push)│                     │                          │
   │                   ▼                     ▼                          │
   │              ┌──────────┐          ┌──────────┐                    │
   │              │Consumer A│          │Consumer B│                    │
   │              └──────────┘          └──────────┘                    │
   │                   │                                                │
   │  5. CONFIRMAÇÃO   │ channel.basicAck(deliveryTag, false)           │
   │                   └────────────────────────────────────────────►   │
   └─────────────────────────────────────────────────────────────────────┘
```

---

## Connections e Channels

### Conexões TCP

Cada aplicação abre **uma conexão TCP** com o broker. Conexões são caras — o RabbitMQ precisa gerenciar SSL/TLS, autenticação, controle de fluxo e heartbeat.

```java
// Criando uma conexão com o RabbitMQ Java Client
ConnectionFactory factory = new ConnectionFactory();
factory.setHost("localhost");
factory.setPort(5672);
factory.setUsername("admin");
factory.setPassword("admin");
factory.setVirtualHost("/");

// Timeout de conexão e heartbeat
factory.setConnectionTimeout(5000);
factory.setRequestedHeartbeat(30);

Connection connection = factory.newConnection();
```

### Canais (Channels)

**Um canal** é um canal lógico multiplexado sobre a conexão TCP. Todas as operações AMQP (publicar, consumir, declarar filas) são realizadas por meio de um canal.

```text
   ┌──────────────────────────────────────┐
   │          Conexão TCP                 │
   │                                      │
   │  ┌──────────┐  ┌──────────┐          │
   │  │ Channel 1│  │ Channel 2│  ...     │
   │  │ (thread) │  │ (thread) │          │
   │  └──────────┘  └──────────┘          │
   └──────────────────────────────────────┘
```

**Boas práticas:**
- Use **um canal por thread** — canais não são thread-safe.
- Não compartilhe canais entre threads sem sincronização.
- Para alta concorrência, use um pool de conexões (ex.: via Spring AMQP).

```java
Channel channel = connection.createChannel();
```

---

## Exchanges

A **Exchange** é o componente de roteamento do RabbitMQ. O producer nunca publica diretamente em uma fila — ele publica em uma exchange com uma routing key, e a exchange decide para qual fila(s) a mensagem será direcionada.

### Tipos de Exchange

| Tipo | Roteamento | Caso de Uso |
|------|-----------|-------------|
| **Direct** | Routing key == binding key (exato) | Task queues, roteamento por código de evento |
| **Topic** | Routing key com wildcards `*` e `#` | Logs com nível e módulo, eventos multi-categoria |
| **Fanout** | Ignora routing key — entrega para todas as filas vinculadas | Notificações broadcast, cache invalidation |
| **Headers** | Com base nos atributos do header da mensagem (ignora routing key) | Roteamento por metadados |
| **Default** | Routing key == nome da fila (exchange vazia `""`) | Publicação direta por nome de fila |

> Os tipos de exchange são detalhados no Capítulo 3.

---

## Filas (Queues)

Uma **fila** é um buffer ordenado (FIFO) de mensagens. Ela existe dentro de um vhost e possui propriedades que definem seu comportamento.

### Propriedades Principais

| Propriedade | Valores | Significado |
|-------------|---------|-------------|
| `durable` | true/false | Sobrevive a reinício do broker |
| `exclusive` | true/false | Exclusiva da conexão que a declarou; deletada ao fechar |
| `auto-delete` | true/false | Deletada quando o último consumer cancela a assinatura |
| `arguments` | Map | `x-message-ttl`, `x-dead-letter-exchange`, `x-max-length`, etc. |

```java
// Declarando uma fila durável
channel.queueDeclare(
    "pedidos",   // nome
    true,        // durable
    false,       // exclusive
    false,       // autoDelete
    null         // arguments
);
```

### Tipos de Fila

| Tipo | Quando usar |
|------|-------------|
| **Classic** | Uso geral; compatibilidade máxima |
| **Quorum** | Alta disponibilidade e durabilidade em clusters — recomendada para produção |
| **Stream** | Consumo a partir de um offset (similar ao Kafka) — RabbitMQ 3.9+ |

---

## Bindings e Routing Keys

Um **binding** conecta uma exchange a uma fila com uma **binding key** (ou critério de headers). Quando uma mensagem chega à exchange com uma routing key que corresponde ao binding, ela é roteada para a fila correspondente.

```java
// Declarando o binding: exchange "eventos" → fila "pedidos" com routing key "pedido.criado"
channel.queueBind(
    "pedidos",          // nome da fila
    "eventos",          // exchange
    "pedido.criado"     // binding key / routing key
);
```

---

## Propriedades de Mensagem (AMQP Basic Properties)

Toda mensagem AMQP carrega um conjunto de propriedades além do payload (corpo).

| Propriedade | Tipo | Descrição |
|-------------|------|-----------|
| `content-type` | String | MIME type do payload (ex.: `application/json`) |
| `content-encoding` | String | Codificação (ex.: `UTF-8`, `gzip`) |
| `delivery-mode` | 1 ou 2 | 1 = transiente (memória); 2 = persistente (disco) |
| `priority` | 0–255 | Prioridade da mensagem (requer fila com `x-max-priority`) |
| `correlation-id` | String | ID de correlação (útil em RPC) |
| `reply-to` | String | Nome da fila para resposta (padrão RPC) |
| `expiration` | String | TTL individual da mensagem em ms |
| `message-id` | String | Identificador único da mensagem |
| `timestamp` | Long | Epoch da publicação |
| `headers` | Map | Cabeçalhos customizados — usados pelo Headers Exchange |

```java
AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
    .contentType("application/json")
    .deliveryMode(2)         // persistente
    .correlationId(UUID.randomUUID().toString())
    .expiration("60000")     // TTL de 60 segundos
    .build();

channel.basicPublish("eventos", "pedido.criado", props, payload);
```

---

## Virtual Hosts (vhosts)

Um **vhost** é um namespace lógico dentro do broker. Ele isola completamente exchanges, filas, bindings e permissões.

```text
   ┌─────────────────────────────────────────┐
   │           RabbitMQ Broker               │
   │                                         │
   │  ┌────────────────┐ ┌────────────────┐  │
   │  │   vhost: /     │ │ vhost: /prod   │  │
   │  │                │ │                │  │
   │  │ exchanges      │ │ exchanges      │  │
   │  │ queues         │ │ queues         │  │
   │  │ bindings       │ │ bindings       │  │
   │  │ permissions    │ │ permissions    │  │
   │  └────────────────┘ └────────────────┘  │
   └─────────────────────────────────────────┘
```

```bash
# CLI: criar um vhost
rabbitmqctl add_vhost /prod

# Conceder permissões ao usuário "app" no vhost /prod
rabbitmqctl set_permissions -p /prod app ".*" ".*" ".*"
```

---

## Consumer e Acknowledgements

Um **consumer** é uma aplicação que se registra em uma fila para receber mensagens via push. O broker empurra mensagens para o consumer respeitando o **prefetch count** configurado.

```java
// Consumer básico — manual acknowledgement
channel.basicQos(10); // prefetch: processa até 10 mensagens por vez

DeliverCallback callback = (consumerTag, delivery) -> {
    try {
        String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
        processar(msg);
        // ACK — confirma o processamento
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    } catch (Exception e) {
        // NACK — requeue=true para tentar novamente
        channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
    }
};

channel.basicConsume("pedidos", false, callback, consumerTag -> {});
```

### Modos de Acknowledgement

| Modo | Quando usar |
|------|------------|
| **Auto ACK** (`autoAck=true`) | Maior throughput; sem garantia de processamento |
| **Manual ACK** (`basicAck`) | Confirmação explícita após processamento — produção |
| **NACK + requeue** (`basicNack(tag, false, true)`) | Recoloca na fila para retry |
| **NACK sem requeue** (`basicNack(tag, false, false)`) | Envia para DLX se configurada |
| **Reject** (`basicReject`) | Equivalente ao NACK de uma mensagem |

---

## Resumo

| Conceito | Papel no RabbitMQ |
|----------|------------------|
| **Connection** | Canal TCP com o broker — cara de criar |
| **Channel** | Canal lógico multiplexado; use um por thread |
| **Exchange** | Roteador — decide para qual fila enviar |
| **Queue** | Buffer de mensagens; durável ou transiente |
| **Binding** | Regra Exchange → Queue com routing key |
| **Properties** | Metadados da mensagem (TTL, priority, correlation-id…) |
| **Vhost** | Namespace de isolamento lógico |
| **ACK/NACK** | Confirmação do consumer ao broker |

---

[← Capítulo anterior](01-introducao.md) | [Próximo capítulo →](03-tipos-de-exchanges.md)
