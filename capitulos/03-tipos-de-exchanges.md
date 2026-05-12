[← Capítulo anterior](02-conceitos-fundamentais.md) | [Próximo capítulo →](04-filas.md)

---

# Capítulo 3 — Tipos de Exchanges

---

## Por que o Tipo de Exchange Importa

A exchange é o coração do roteamento no RabbitMQ. Escolher o tipo correto impacta diretamente na flexibilidade do roteamento, desempenho e manutenibilidade da solução. O RabbitMQ oferece quatro tipos principais: **Direct**, **Topic**, **Fanout** e **Headers**, além da **Default Exchange** implícita.

---

## Direct Exchange

A **Direct Exchange** roteia mensagens para filas cujo binding key é **exatamente igual** à routing key da mensagem.

```text
   ┌─────────────────────────────────────────────────────────┐
   │                   DIRECT EXCHANGE                        │
   │                                                          │
   │  Producer                                                │
   │  ┌──────────┐  routing_key="pedido.criado"              │
   │  │  App A   │ ══════════════════════════════╗            │
   │  └──────────┘                               ║            │
   │                                             ▼            │
   │                              ┌─────────────────────┐    │
   │                              │   Direct Exchange   │    │
   │                              │   "eventos"         │    │
   │                              └──────┬──────┬───────┘    │
   │              binding_key=           │      │             │
   │              "pedido.criado"        ▼      │             │
   │                          ┌──────────────┐  │ binding_key │
   │                          │ Queue        │  │ "pedido.    │
   │                          │ "pedidos"    │  │ cancelado"  │
   │                          └──────────────┘  ▼             │
   │                                    ┌──────────────┐      │
   │                                    │ Queue        │      │
   │                                    │ "cancelados" │      │
   │                                    └──────────────┘      │
   └─────────────────────────────────────────────────────────┘
```

### Declaração e Uso

```java
// Declarar a exchange
channel.exchangeDeclare("eventos", BuiltinExchangeType.DIRECT, true);

// Declarar filas e bindings
channel.queueDeclare("pedidos", true, false, false, null);
channel.queueBind("pedidos", "eventos", "pedido.criado");

channel.queueDeclare("cancelados", true, false, false, null);
channel.queueBind("cancelados", "eventos", "pedido.cancelado");

// Publicar com routing key específica
channel.basicPublish("eventos", "pedido.criado", props, payload);
```

### Quando Usar

- Roteamento por tipo/código de evento (ex.: `order.created`, `order.cancelled`).
- Task queues com múltiplos tipos de tarefa no mesmo exchange.
- Substituição da Default Exchange com controle explícito.

---

## Topic Exchange

A **Topic Exchange** roteia com base em routing keys no formato `palavra1.palavra2.palavraN`, suportando dois wildcards:

| Wildcard | Significado |
|----------|------------|
| `*` | Substitui **exatamente uma** palavra |
| `#` | Substitui **zero ou mais** palavras |

```text
   ┌─────────────────────────────────────────────────────────────┐
   │                   TOPIC EXCHANGE                             │
   │                                                              │
   │  Routing keys publicadas:                                    │
   │  • "pedido.criado.sp"                                        │
   │  • "pedido.cancelado.rj"                                     │
   │  • "estoque.atualizado.sp"                                   │
   │                                                              │
   │                      ┌───────────────────┐                  │
   │                      │   Topic Exchange  │                  │
   │                      │   "eventos"       │                  │
   │                      └──┬───────┬────────┘                  │
   │                         │       │                           │
   │  binding="pedido.#"     │       │ binding="*.*.sp"          │
   │                         ▼       ▼                           │
   │                   ┌──────────┐ ┌──────────┐                 │
   │                   │ Queue    │ │ Queue    │                 │
   │                   │"pedidos" │ │ "regiao- │                 │
   │                   │(recebe   │ │  sp"     │                 │
   │                   │criado +  │ │(recebe   │                 │
   │                   │cancelado)│ │criado.sp+│                 │
   │                   └──────────┘ │estoque.  │                 │
   │                                │sp)       │                 │
   │                                └──────────┘                 │
   └─────────────────────────────────────────────────────────────┘
```

### Declaração e Uso

```java
channel.exchangeDeclare("eventos", BuiltinExchangeType.TOPIC, true);

// Fila que recebe qualquer evento de pedido
channel.queueDeclare("pedidos", true, false, false, null);
channel.queueBind("pedidos", "eventos", "pedido.#");

// Fila que recebe qualquer evento da região SP
channel.queueDeclare("regiao-sp", true, false, false, null);
channel.queueBind("regiao-sp", "eventos", "*.*.sp");

// Publica — será roteado para "pedidos" e "regiao-sp"
channel.basicPublish("eventos", "pedido.criado.sp", props, payload);
```

### Exemplos de Correspondência

| Routing Key | `pedido.#` | `*.*.sp` | `pedido.*.sp` |
|-------------|-----------|---------|--------------|
| `pedido.criado.sp` | ✅ | ✅ | ✅ |
| `pedido.cancelado.rj` | ✅ | ❌ | ❌ |
| `estoque.atualizado.sp` | ❌ | ✅ | ❌ |
| `pedido.criado` | ✅ | ❌ | ❌ |

### Quando Usar

- Sistemas de logging com nível e módulo (`app.error.checkout`, `app.info.estoque`).
- Eventos com múltiplas dimensões de categorização (tipo + região + serviço).
- Qualquer cenário que precise de roteamento flexível e hierárquico.

---

## Fanout Exchange

A **Fanout Exchange** ignora completamente a routing key e entrega cópias da mensagem para **todas as filas** que estão vinculadas a ela.

```text
   ┌─────────────────────────────────────────────────────────────┐
   │                   FANOUT EXCHANGE                            │
   │                                                              │
   │  Producer                                                    │
   │  ┌──────────┐  routing_key=(qualquer — ignorada)            │
   │  │  App A   │ ════════════════════════╗                      │
   │  └──────────┘                         ║                      │
   │                                       ▼                      │
   │                        ┌──────────────────────┐             │
   │                        │   Fanout Exchange    │             │
   │                        │   "notificacoes"     │             │
   │                        └──┬──────┬──────┬─────┘             │
   │                           │      │      │                   │
   │                           ▼      ▼      ▼                   │
   │                    ┌──────┐ ┌──────┐ ┌──────┐              │
   │                    │Email │ │Push  │ │Audit │              │
   │                    │Queue │ │Queue │ │Queue │              │
   │                    └──────┘ └──────┘ └──────┘              │
   └─────────────────────────────────────────────────────────────┘
```

### Declaração e Uso

```java
channel.exchangeDeclare("notificacoes", BuiltinExchangeType.FANOUT, true);

// Cada subscriber declara sua própria fila e faz o binding
channel.queueDeclare("email-queue", true, false, false, null);
channel.queueBind("email-queue", "notificacoes", ""); // routing key ignorada

channel.queueDeclare("push-queue", true, false, false, null);
channel.queueBind("push-queue", "notificacoes", "");

channel.queueDeclare("audit-queue", true, false, false, null);
channel.queueBind("audit-queue", "notificacoes", "");

// Publicar — todas as filas recebem a mesma mensagem
channel.basicPublish("notificacoes", "", props, payload);
```

### Filas Exclusivas para Pub/Sub

Para o padrão publish/subscribe onde cada consumer tem sua própria fila temporária:

```java
// Fila exclusiva — deletada quando o consumer desconecta
String queueName = channel.queueDeclare().getQueue(); // nome gerado automaticamente
channel.queueBind(queueName, "notificacoes", "");
```

### Quando Usar

- Notificações broadcast para múltiplos serviços.
- Cache invalidation — avisar todos os nós para limpar o cache.
- Pub/Sub clássico com múltiplos subscribers independentes.
- Cópia de mensagens para fila de auditoria.

---

## Headers Exchange

A **Headers Exchange** ignora a routing key e roteia com base nos **headers da mensagem** (atributo `headers` das `BasicProperties`). O binding especifica os headers esperados e se a correspondência deve ser de **todos** (`x-match: all`) ou de **qualquer um** (`x-match: any`).

```text
   ┌──────────────────────────────────────────────────────────────┐
   │                   HEADERS EXCHANGE                            │
   │                                                              │
   │  Mensagem publicada com headers:                             │
   │  { "region": "SP", "type": "order", "priority": "high" }   │
   │                                                              │
   │                      ┌───────────────────┐                  │
   │                      │ Headers Exchange  │                  │
   │                      │  "roteador"       │                  │
   │                      └──┬───────┬────────┘                  │
   │                         │       │                           │
   │  binding headers:       │       │ binding headers:          │
   │  { region: SP,          │       │ { type: order }           │
   │    type: order }        │       │ x-match: any              │
   │  x-match: all           │       │                           │
   │                         ▼       ▼                           │
   │                   ┌──────────┐ ┌──────────┐                 │
   │                   │ Queue SP │ │ Queue    │                 │
   │                   │ (recebe) │ │ Orders   │                 │
   │                   └──────────┘ │ (recebe) │                 │
   │                                └──────────┘                 │
   └──────────────────────────────────────────────────────────────┘
```

### Declaração e Uso

```java
channel.exchangeDeclare("roteador", BuiltinExchangeType.HEADERS, true);

// Binding com x-match: all (todos os headers devem corresponder)
Map<String, Object> bindingAll = new HashMap<>();
bindingAll.put("x-match", "all");
bindingAll.put("region", "SP");
bindingAll.put("type", "order");
channel.queueBind("queue-sp-orders", "roteador", "", bindingAll);

// Binding com x-match: any (qualquer header corresponde)
Map<String, Object> bindingAny = new HashMap<>();
bindingAny.put("x-match", "any");
bindingAny.put("type", "order");
channel.queueBind("queue-orders", "roteador", "", bindingAny);

// Publicar com headers
Map<String, Object> msgHeaders = new HashMap<>();
msgHeaders.put("region", "SP");
msgHeaders.put("type", "order");
msgHeaders.put("priority", "high");

AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
    .headers(msgHeaders)
    .build();

channel.basicPublish("roteador", "", props, payload);
```

### Quando Usar

- Roteamento por múltiplos atributos de negócio (região + tipo + prioridade).
- Quando a routing key não é suficiente para expressar o critério de roteamento.
- Integração com sistemas que adicionam metadados nos headers.

> **Atenção:** Headers Exchange é mais lenta que Direct e Fanout devido à inspeção dos headers. Use apenas quando o roteamento por routing key não for suficiente.

---

## Default Exchange (Exchange Vazia)

A **Default Exchange** é uma Direct Exchange pré-declarada com nome vazio `""`. Toda fila é automaticamente vinculada a ela usando o nome da fila como routing key.

```java
// Publicar diretamente para uma fila pelo nome — sem declarar exchange explicitamente
channel.basicPublish(
    "",          // Default Exchange
    "pedidos",   // routing key == nome da fila
    null,
    payload
);
```

### Quando Usar

- Prototipagem rápida e testes.
- Quando não há necessidade de roteamento complexo.
- Produção simples onde apenas uma fila é o destino.

---

## Exchanges Internas (Internal)

Uma exchange marcada como `internal: true` não pode ser publicada diretamente por um producer. Ela só recebe mensagens de **outras exchanges** via exchange-to-exchange binding (E2E).

```java
// Exchange interna — apenas outras exchanges podem publicar nela
channel.exchangeDeclare("auditoria-interna", BuiltinExchangeType.FANOUT, true, false, true, null);

// Exchange-to-Exchange binding: "eventos" → "auditoria-interna"
channel.exchangeBind("auditoria-interna", "eventos", "");
```

Isso permite criar topologias de roteamento em cascata sem expor exchanges intermediárias.

---

## Comparativo Final

| Critério | Direct | Topic | Fanout | Headers |
|----------|--------|-------|--------|---------|
| **Critério de roteamento** | Routing key exata | Routing key com wildcards | Nenhum (broadcast) | Headers da mensagem |
| **Velocidade** | Alta | Alta | Muito alta | Moderada |
| **Flexibilidade** | Baixa | Alta | Nenhuma (sempre broadcast) | Muito alta |
| **Wildcards** | Não | `*` e `#` | N/A | Não |
| **Caso de uso típico** | Eventos por tipo | Logs, eventos multi-nível | Pub/Sub, notificações | Roteamento por metadados |

---

## Resumo

- **Direct:** routing key exata — use para eventos tipados e task queues.
- **Topic:** wildcards `*` e `#` — use para hierarquias de eventos.
- **Fanout:** broadcast — use para pub/sub e notificações.
- **Headers:** metadados — use quando a routing key não é suficiente.
- **Default:** nome da fila como routing key — use para prototipagem.

---

[← Capítulo anterior](02-conceitos-fundamentais.md) | [Próximo capítulo →](04-filas.md)
