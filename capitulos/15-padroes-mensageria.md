[← Capítulo anterior](14-spring-boot.md) | [Próximo capítulo →](16-boas-praticas.md)

---

# Capítulo 15 — Padrões de Mensageria

---

## Visão Geral dos Padrões

Os padrões de mensageria (Enterprise Integration Patterns — EIP) fornecem soluções reutilizáveis para problemas comuns de comunicação assíncrona. O RabbitMQ implementa nativamente a maioria deles graças à flexibilidade de seus tipos de exchange.

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              PADRÕES IMPLEMENTADOS COM RABBITMQ                   │
   │                                                                  │
   │  ┌───────────────┐  ┌────────────────┐  ┌───────────────────┐   │
   │  │  Work Queue   │  │  Pub/Subscribe │  │  Request/Reply   │   │
   │  │  (Task Queue) │  │  (Fanout)      │  │  (RPC pattern)   │   │
   │  └───────────────┘  └────────────────┘  └───────────────────┘   │
   │  ┌───────────────┐  ┌────────────────┐  ┌───────────────────┐   │
   │  │    Routing    │  │    Topics      │  │  Event-Driven    │   │
   │  │(Direct Exch.) │  │(Topic Exchange)│  │  Architecture    │   │
   │  └───────────────┘  └────────────────┘  └───────────────────┘   │
   └──────────────────────────────────────────────────────────────────┘
```

---

## 1. Work Queue (Task Queue)

O padrão Work Queue distribui tarefas entre múltiplos workers de forma round-robin. É o padrão mais simples — um producer envia para a Default Exchange com o nome da fila.

```text
   ┌──────────────────────────────────────────────────────────────┐
   │                    WORK QUEUE                                │
   │                                                              │
   │  Producer          Queue "tarefas"                           │
   │  ┌──────────┐      ┌─────────────────────────┐              │
   │  │  App A   │─────►│[T1][T2][T3][T4][T5]...  │              │
   │  └──────────┘      └────────────┬────────────┘              │
   │                                 │                            │
   │                  ┌──────────────┼──────────────┐             │
   │                  ▼              ▼              ▼             │
   │            ┌──────────┐  ┌──────────┐  ┌──────────┐         │
   │            │ Worker 1 │  │ Worker 2 │  │ Worker 3 │         │
   │            │  (T1,T4) │  │  (T2,T5) │  │  (T3)   │         │
   │            └──────────┘  └──────────┘  └──────────┘         │
   └──────────────────────────────────────────────────────────────┘
```

```java
// Producer
channel.queueDeclare("tarefas", true, false, false, null);
channel.basicPublish("", "tarefas",
    new AMQP.BasicProperties.Builder().deliveryMode(2).build(),
    tarefa.getBytes());

// Worker com ACK manual e prefetch de 1 (fair dispatch)
channel.basicQos(1);
channel.basicConsume("tarefas", false, (tag, delivery) -> {
    executarTarefa(delivery.getBody());
    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
}, tag -> {});
```

**Uso típico:** Processamento de imagens, envio de emails, geração de relatórios, indexação.

---

## 2. Publish/Subscribe

Cada subscriber recebe uma **cópia independente** de cada mensagem. Implementado com Fanout Exchange.

```text
   ┌──────────────────────────────────────────────────────────────┐
   │                  PUBLISH/SUBSCRIBE                           │
   │                                                              │
   │  Publisher                                                   │
   │  ┌──────────┐   Fanout Exchange "notificacoes"               │
   │  │  App A   │──► [todas as filas recebem cópia]              │
   │  └──────────┘              │                                 │
   │                ┌───────────┼───────────┐                    │
   │                ▼           ▼           ▼                    │
   │          ┌──────────┐ ┌──────────┐ ┌──────────┐            │
   │          │ e-mail   │ │  push    │ │  SMS     │            │
   │          │ service  │ │  notif   │ │  service │            │
   │          └──────────┘ └──────────┘ └──────────┘            │
   └──────────────────────────────────────────────────────────────┘
```

```java
// Configuração
channel.exchangeDeclare("notificacoes", BuiltinExchangeType.FANOUT, true);

// Cada subscriber cria sua fila e faz bind
String myQueue = channel.queueDeclare().getQueue(); // fila exclusiva temporária
channel.queueBind(myQueue, "notificacoes", "");

// Publisher
channel.basicPublish("notificacoes", "", null, evento.getBytes());
```

**Uso típico:** Notificações de eventos (pedido criado, pagamento aprovado), cache invalidation, broadcast de configuração.

---

## 3. Routing (Roteamento Seletivo)

Subscribers recebem apenas mensagens que correspondem à sua routing key. Implementado com Direct Exchange.

```text
   ┌──────────────────────────────────────────────────────────────┐
   │                      ROUTING                                  │
   │                                                              │
   │  Producer                Direct Exchange "logs"              │
   │  ┌──────────┐                                                │
   │  │ error    │──── "error" ──► Queue "critical"               │
   │  │ warning  │                      │                         │
   │  │ info     │──── "warning" ───► Queue "all"                 │
   │  └──────────┘──── "info" ──────► Queue "all"                 │
   │                                      │                       │
   │                              Consumer de logs               │
   └──────────────────────────────────────────────────────────────┘
```

```java
channel.exchangeDeclare("logs", BuiltinExchangeType.DIRECT, true);

// Queue "critical" — apenas erros
channel.queueBind("critical", "logs", "error");

// Queue "all" — todos os níveis
channel.queueBind("all", "logs", "error");
channel.queueBind("all", "logs", "warning");
channel.queueBind("all", "logs", "info");

// Publicar
channel.basicPublish("logs", "error", null, "DB Connection failed".getBytes());
```

---

## 4. Topics (Roteamento Hierárquico)

Extensão do roteamento com wildcards `*` e `#`. Implementado com Topic Exchange.

```text
   ┌──────────────────────────────────────────────────────────────┐
   │                       TOPICS                                  │
   │                                                              │
   │  Topic Exchange "eventos"                                    │
   │                                                              │
   │  "pedido.criado.sp"   ──► pedido.#    ──► Queue "pedidos"   │
   │  "pedido.criado.sp"   ──► *.*.sp      ──► Queue "regiao-sp" │
   │  "estoque.atualizado" ──► estoque.*   ──► Queue "estoque"   │
   └──────────────────────────────────────────────────────────────┘
```

```java
channel.exchangeDeclare("eventos", BuiltinExchangeType.TOPIC, true);

channel.queueBind("pedidos",    "eventos", "pedido.#");
channel.queueBind("regiao-sp",  "eventos", "*.*.sp");
channel.queueBind("estoque",    "eventos", "estoque.*");
```

---

## 5. Request/Reply (RPC Assíncrono)

O producer envia uma solicitação e aguarda uma resposta em uma fila de reply. O `correlation-id` vincula cada resposta à sua solicitação.

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │                    REQUEST/REPLY (RPC)                            │
   │                                                                  │
   │  Client                  Server                                  │
   │  ┌────────────┐          ┌────────────────────┐                  │
   │  │            │─request─►│  Queue "calculos"  │                  │
   │  │  reply-to  │          └──────────┬─────────┘                  │
   │  │  = "amq.  │                     │                             │
   │  │  gen-xyz" │          ┌──────────▼─────────┐                  │
   │  │  corr-id  │          │ Server processa    │                  │
   │  │  = "abc"  │          └──────────┬─────────┘                  │
   │  │            │◄──response─────────┘                             │
   │  │  (corr-id │  Queue "amq.gen-xyz"                              │
   │  │   = "abc")│  (fila temporária do client)                      │
   │  └────────────┘                                                  │
   └──────────────────────────────────────────────────────────────────┘
```

```java
// Client RPC
String replyQueueName = channel.queueDeclare().getQueue(); // fila exclusiva

// Mapa de correlações pendentes
Map<String, CompletableFuture<String>> pendentes = new ConcurrentHashMap<>();

// Consumer da fila de reply
channel.basicConsume(replyQueueName, true, (tag, delivery) -> {
    String corrId = delivery.getProperties().getCorrelationId();
    CompletableFuture<String> future = pendentes.remove(corrId);
    if (future != null) {
        future.complete(new String(delivery.getBody(), StandardCharsets.UTF_8));
    }
}, tag -> {});

// Enviar requisição
public CompletableFuture<String> calcular(String expressao) throws IOException {
    String corrId = UUID.randomUUID().toString();
    CompletableFuture<String> future = new CompletableFuture<>();
    pendentes.put(corrId, future);

    AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
        .replyTo(replyQueueName)
        .correlationId(corrId)
        .build();

    channel.basicPublish("", "calculos", props, expressao.getBytes());
    return future;
}
```

```java
// Server RPC
channel.basicConsume("calculos", false, (tag, delivery) -> {
    String resultado = calcular(new String(delivery.getBody()));

    AMQP.BasicProperties replyProps = new AMQP.BasicProperties.Builder()
        .correlationId(delivery.getProperties().getCorrelationId())
        .build();

    channel.basicPublish(
        "",
        delivery.getProperties().getReplyTo(),
        replyProps,
        resultado.getBytes()
    );
    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
}, tag -> {});
```

---

## 6. Event-Driven Architecture (EDA)

No padrão EDA, serviços publicam eventos de domínio e outros serviços reagem de forma independente — sem acoplamento direto.

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              EVENT-DRIVEN ARCHITECTURE                            │
   │                                                                  │
   │  Order Service         Topic Exchange "domain.events"            │
   │  ┌────────────┐                                                   │
   │  │ Pedido     │──"order.created"──►┌──────────────────────────┐  │
   │  │ Criado     │                    │ Subscribers:             │  │
   │  └────────────┘                    │                          │  │
   │                                    │ Inventory Service        │  │
   │  Payment Service                   │  (order.#)               │  │
   │  ┌────────────┐                    │                          │  │
   │  │ Pagamento  │──"payment.done"───►│ Notification Service     │  │
   │  │ Aprovado   │                    │  (#)                     │  │
   │  └────────────┘                    │                          │  │
   │                                    │ Analytics Service        │  │
   │                                    │  (*.created)             │  │
   │                                    └──────────────────────────┘  │
   └──────────────────────────────────────────────────────────────────┘
```

### Convenção de Routing Keys para EDA

```
dominio.entidade.acao
```

| Routing Key | Significado |
|------------|------------|
| `order.created` | Pedido foi criado |
| `order.cancelled` | Pedido foi cancelado |
| `payment.approved` | Pagamento aprovado |
| `payment.failed` | Pagamento falhou |
| `inventory.updated` | Estoque atualizado |

```java
// Publisher de eventos de domínio
@Component
@RequiredArgsConstructor
public class DomainEventPublisher {

    private final RabbitTemplate rabbitTemplate;

    public void publish(DomainEvent event) {
        String routingKey = event.getDomain() + "." + event.getAction();

        rabbitTemplate.convertAndSend(
            "domain.events",
            routingKey,
            event,
            msg -> {
                msg.getMessageProperties().setMessageId(event.getId());
                msg.getMessageProperties().setTimestamp(new Date());
                msg.getMessageProperties().setContentType("application/json");
                return msg;
            }
        );
    }
}
```

---

## 7. Saga Pattern com Mensageria

O **Saga Pattern** coordena transações distribuídas entre microsserviços usando sequências de eventos e compensações:

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              SAGA — COREOGRAFIA                                   │
   │                                                                  │
   │  Order ──"order.created"──► Inventory ──"stock.reserved"──►      │
   │         ◄──"stock.failed"──             ◄──"payment.failed"──    │
   │  Payment ──"payment.completed"──► Shipping ──"shipped"──►         │
   │                                                                  │
   │  Em caso de falha: cada serviço publica evento de compensação    │
   └──────────────────────────────────────────────────────────────────┘
```

```java
// Compensation publisher
@RabbitListener(queues = "stock.reserve")
public void reservarEstoque(OrderCreatedEvent event, Channel channel,
        @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
    try {
        inventoryService.reserve(event.getItems());
        rabbitTemplate.convertAndSend("domain.events", "stock.reserved",
            new StockReservedEvent(event.getOrderId()));
        channel.basicAck(tag, false);
    } catch (InsufficientStockException e) {
        // Compensação
        rabbitTemplate.convertAndSend("domain.events", "stock.failed",
            new StockFailedEvent(event.getOrderId(), e.getMessage()));
        channel.basicAck(tag, false);
    }
}
```

---

## Resumo dos Padrões

| Padrão | Exchange | Uso |
|--------|---------|-----|
| **Work Queue** | Default / Direct | Distribuição de tarefas entre workers |
| **Pub/Subscribe** | Fanout | Broadcast para todos os subscribers |
| **Routing** | Direct | Subscribers seletivos por tipo de mensagem |
| **Topics** | Topic | Subscrição hierárquica com wildcards |
| **Request/Reply (RPC)** | Default + reply-to | Comunicação request-response assíncrona |
| **EDA** | Topic | Eventos de domínio desacoplados |
| **Saga** | Topic / Direct | Transações distribuídas entre microsserviços |

---

[← Capítulo anterior](14-spring-boot.md) | [Próximo capítulo →](16-boas-praticas.md)
