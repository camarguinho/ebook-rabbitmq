[← Capítulo anterior](05-confirmacao-mensagens.md) | [Próximo capítulo →](07-ttl-expiracao.md)

---

# Capítulo 6 — Dead Letter Exchange (DLX)

---

## O que é Dead Letter Exchange

A **Dead Letter Exchange (DLX)** é uma exchange para onde o RabbitMQ encaminha automaticamente mensagens que se tornaram "mortas" — isto é, mensagens que não puderam ser processadas e não devem simplesmente ser descartadas.

Uma mensagem é enviada para a DLX quando:

1. **NACK sem requeue:** O consumer rejeitou a mensagem com `basicNack(tag, false, false)` ou `basicReject(tag, false)`.
2. **TTL expirou:** A mensagem permaneceu na fila além do tempo de vida configurado.
3. **Overflow (max-length/max-length-bytes):** A fila atingiu seu limite e a estratégia é `reject-publish` ou a mensagem mais antiga foi descartada com `drop-head`.

```text
   ┌───────────────────────────────────────────────────────────────┐
   │                FLUXO COM DEAD LETTER EXCHANGE                  │
   │                                                               │
   │  Producer ──► Exchange ──► Queue (pedidos)                    │
   │                                  │                            │
   │                              Consumer                         │
   │                                  │ NACK / TTL / overflow      │
   │                                  ▼                            │
   │                         ┌─────────────────┐                  │
   │                         │  DLX Exchange   │                  │
   │                         │  "dlx"          │                  │
   │                         └────────┬────────┘                  │
   │                                  │ routing key               │
   │                                  ▼                            │
   │                         ┌─────────────────┐                  │
   │                         │  Dead Letter    │                  │
   │                         │  Queue (DLQ)    │                  │
   │                         │  "pedidos.dlq"  │                  │
   │                         └─────────────────┘                  │
   │                                  │                            │
   │                         Consumer de DLQ                       │
   │                         (análise / reprocessamento)           │
   └───────────────────────────────────────────────────────────────┘
```

---

## Configuração Básica de DLX

### Passo 1: Configurar a DLX na Fila

A DLX é configurada no momento da declaração da fila com os argumentos `x-dead-letter-exchange` e, opcionalmente, `x-dead-letter-routing-key`.

```java
// Declarar a DLX (pode ser qualquer tipo de exchange)
channel.exchangeDeclare("dlx", BuiltinExchangeType.DIRECT, true);

// Declarar a Dead Letter Queue
channel.queueDeclare("pedidos.dlq", true, false, false, null);
channel.queueBind("pedidos.dlq", "dlx", "pedido.failed");

// Declarar a fila principal com DLX configurada
Map<String, Object> args = new HashMap<>();
args.put("x-dead-letter-exchange", "dlx");
args.put("x-dead-letter-routing-key", "pedido.failed");

channel.queueDeclare("pedidos", true, false, false, args);
```

### Passo 2: Consumer com NACK para DLX

```java
channel.basicQos(10);

channel.basicConsume("pedidos", false, (consumerTag, delivery) -> {
    try {
        processarPedido(delivery.getBody());
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    } catch (BusinessException e) {
        // Erro permanente → vai para DLQ
        log.error("Erro de negócio irrecuperável: {}", e.getMessage());
        channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
    } catch (TransientException e) {
        // Erro temporário → recoloca na fila
        channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
    }
}, consumerTag -> {});
```

---

## Headers Adicionados pelo RabbitMQ na DLQ

Quando o RabbitMQ envia uma mensagem para a DLX, ele adiciona automaticamente os seguintes headers na mensagem:

| Header | Tipo | Conteúdo |
|--------|------|----------|
| `x-death[0].count` | Long | Número de vezes que a mensagem morreu |
| `x-death[0].reason` | String | `rejected`, `expired`, ou `maxlen` |
| `x-death[0].queue` | String | Nome da fila original |
| `x-death[0].time` | Timestamp | Data/hora da morte |
| `x-death[0].exchange` | String | Exchange original |
| `x-death[0].routing-keys` | List | Routing keys originais |
| `x-first-death-queue` | String | Fila da primeira morte (desde 3.10) |
| `x-first-death-reason` | String | Razão da primeira morte (desde 3.10) |
| `x-first-death-exchange` | String | Exchange da primeira morte (desde 3.10) |

```java
// Lendo headers de morte no consumer da DLQ
channel.basicConsume("pedidos.dlq", false, (consumerTag, delivery) -> {
    Map<String, Object> headers = delivery.getProperties().getHeaders();

    @SuppressWarnings("unchecked")
    List<Map<String, Object>> xDeath = (List<Map<String, Object>>) headers.get("x-death");

    if (xDeath != null && !xDeath.isEmpty()) {
        Map<String, Object> lastDeath = xDeath.get(0);
        String reason  = (String) lastDeath.get("reason");
        String queue   = (String) lastDeath.get("queue");
        Long count     = (Long)   lastDeath.get("count");

        log.warn("Mensagem morta: reason={}, queue={}, tentativas={}", reason, queue, count);
    }

    // Analisar, alertar ou reprocessar
    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
}, consumerTag -> {});
```

---

## Padrão Retry com DLX e TTL

Um dos padrões mais poderosos com DLX é a implementação de **retry com backoff exponencial** usando filas intermediárias com TTL:

```text
   ┌─────────────────────────────────────────────────────────────────┐
   │              RETRY PATTERN COM DLX + TTL                        │
   │                                                                 │
   │  ┌──────────────┐                                               │
   │  │ Queue        │ ──NACK──► ┌──────────────────────────────┐   │
   │  │ "pedidos"    │           │   DLX "retry-exchange"       │   │
   │  │              │           └─────────────┬────────────────┘   │
   │  │  Consumer    │                         │                    │
   │  └──────────────┘                         ▼                    │
   │         ▲                    ┌─────────────────────────────┐   │
   │         │                    │  Queue "pedidos.retry"      │   │
   │         │                    │  TTL: 5.000ms               │   │
   │         │                    │  DLX: "pedidos-exchange"    │   │
   │         │                    │  (volta para a fila orig.)  │   │
   │         │                    └─────────────────────────────┘   │
   │         │                              │ (expirou)             │
   │         └──────────────────────────────┘                       │
   │                                                                 │
   │  Após N tentativas → fila "pedidos.dlq" final                  │
   └─────────────────────────────────────────────────────────────────┘
```

### Implementação do Retry com Backoff

```java
// Setup das exchanges
channel.exchangeDeclare("pedidos-exchange", BuiltinExchangeType.DIRECT, true);
channel.exchangeDeclare("retry-exchange", BuiltinExchangeType.DIRECT, true);
channel.exchangeDeclare("dlx-final", BuiltinExchangeType.DIRECT, true);

// Fila final de dead letters
channel.queueDeclare("pedidos.dlq", true, false, false, null);
channel.queueBind("pedidos.dlq", "dlx-final", "pedidos");

// Fila de retry com TTL de 5 segundos → volta para a exchange principal
Map<String, Object> retryArgs = new HashMap<>();
retryArgs.put("x-message-ttl", 5_000L);
retryArgs.put("x-dead-letter-exchange", "pedidos-exchange");
retryArgs.put("x-dead-letter-routing-key", "pedidos");
channel.queueDeclare("pedidos.retry", true, false, false, retryArgs);
channel.queueBind("pedidos.retry", "retry-exchange", "pedidos");

// Fila principal com DLX apontando para retry
Map<String, Object> mainArgs = new HashMap<>();
mainArgs.put("x-dead-letter-exchange", "retry-exchange");
mainArgs.put("x-dead-letter-routing-key", "pedidos");
channel.queueDeclare("pedidos", true, false, false, mainArgs);
channel.queueBind("pedidos", "pedidos-exchange", "pedidos");
```

```java
// Consumer com controle de tentativas
private static final int MAX_RETRIES = 3;

channel.basicConsume("pedidos", false, (consumerTag, delivery) -> {
    int retryCount = getRetryCount(delivery.getProperties().getHeaders());

    try {
        processarPedido(delivery.getBody());
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    } catch (Exception e) {
        if (retryCount >= MAX_RETRIES) {
            log.error("Máximo de tentativas atingido. Enviando para DLQ final.");
            // Publicar diretamente na DLQ final com headers de diagnóstico
            Map<String, Object> dlqHeaders = new HashMap<>();
            dlqHeaders.put("x-final-reason", e.getMessage());
            dlqHeaders.put("x-retry-count", retryCount);
            AMQP.BasicProperties dlqProps = new AMQP.BasicProperties.Builder()
                .headers(dlqHeaders).build();
            channel.basicPublish("dlx-final", "pedidos", dlqProps, delivery.getBody());
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        } else {
            // NACK → vai para retry-exchange → pedidos.retry → aguarda TTL → volta
            channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
        }
    }
}, consumerTag -> {});

private int getRetryCount(Map<String, Object> headers) {
    if (headers == null) return 0;
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> deaths = (List<Map<String, Object>>) headers.get("x-death");
    if (deaths == null || deaths.isEmpty()) return 0;
    return deaths.stream()
        .mapToInt(d -> ((Long) d.getOrDefault("count", 0L)).intValue())
        .sum();
}
```

---

## DLX com TTL por Fila

Combinar `x-message-ttl` com `x-dead-letter-exchange` cria filas de delay nativas — mensagens expiram e são enviadas automaticamente para a DLX:

```java
// Fila onde mensagens ficam esperando 30 segundos e depois vão para DLX
Map<String, Object> args = new HashMap<>();
args.put("x-message-ttl", 30_000L);               // 30s
args.put("x-dead-letter-exchange", "principal");   // após expirar, vai aqui
args.put("x-dead-letter-routing-key", "processar");
channel.queueDeclare("delay-30s", true, false, false, args);
```

Isso implementa o padrão **Delayed Message** sem necessidade do plugin `rabbitmq_delayed_message_exchange`.

---

## Monitoramento da DLQ

Uma DLQ que cresce sem ser processada indica um problema sistêmico. Configure alertas:

```bash
# Verificar mensagens na DLQ
rabbitmqctl list_queues name messages --filter "^.*\\.dlq$"

# Output esperado:
# pedidos.dlq    0     ← saudável
# pagamentos.dlq 1847  ← alerta!
```

```yaml
# prometheus-alert.yml
- alert: DLQMensagensAcumuladas
  expr: rabbitmq_queue_messages{queue=~".*\\.dlq"} > 100
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "DLQ {{ $labels.queue }} acumulando mensagens"
    description: "{{ $value }} mensagens na DLQ. Verificar consumers e logs."
```

---

## Boas Práticas com DLX

| Prática | Por quê |
|---------|---------|
| **Sempre configure DLX em filas de produção** | Evita perda de mensagens com erros permanentes |
| **Separe DLQ por domínio** | `pedidos.dlq`, `pagamentos.dlq` — facilita análise |
| **Monitore o tamanho da DLQ** | Crescimento indica bug ou falha sistêmica |
| **Implemente consumer da DLQ** | Mensagens na DLQ devem ser analisadas e reprocessadas |
| **Use x-delivery-limit em Quorum Queues** | Controle automático de poison messages |
| **Não use requeue=true para erros permanentes** | Causa loop infinito e bloqueia a fila |
| **Adicione correlation-id e message-id** | Facilita rastreability de mensagens mortas |

---

## Resumo

| Conceito | Descrição |
|----------|-----------|
| **DLX** | Exchange que recebe mensagens "mortas" (rejeitadas, expiradas, overflow) |
| **DLQ** | Fila vinculada à DLX — armazena mensagens para análise |
| **Motivos de death** | `rejected`, `expired`, `maxlen` |
| **x-death header** | Metadados automáticos de rastreamento adicionados pelo broker |
| **Retry Pattern** | DLX + TTL para reenvio com backoff sem código complexo |
| **x-delivery-limit** | Quorum Queues — limite automático de reentregas |

---

[← Capítulo anterior](05-confirmacao-mensagens.md) | [Próximo capítulo →](07-ttl-expiracao.md)
