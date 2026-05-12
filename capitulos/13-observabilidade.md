[← Capítulo anterior](12-performance-tuning.md) | [Próximo capítulo →](14-spring-boot.md)

---

# Capítulo 13 — Observabilidade

---

## Pilares da Observabilidade no RabbitMQ

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │              OBSERVABILIDADE DO RABBITMQ                          │
   │                                                                  │
   │  ┌──────────────────┐  ┌──────────────────┐  ┌────────────────┐ │
   │  │     MÉTRICAS     │  │      LOGS        │  │   TRACING      │ │
   │  │                  │  │                  │  │                │ │
   │  │ Prometheus       │  │ Logs estruturados│  │ OpenTelemetry  │ │
   │  │ Management API   │  │ (JSON)           │  │ correlation-id │ │
   │  │ Grafana          │  │ ELK Stack        │  │                │ │
   │  └──────────────────┘  └──────────────────┘  └────────────────┘ │
   │                                                                  │
   │  Ferramenta nativa: Management UI (porta 15672)                  │
   └──────────────────────────────────────────────────────────────────┘
```

---

## Management UI

O plugin `rabbitmq_management` expõe uma interface web na porta `15672` com visibilidade completa do broker.

```bash
rabbitmq-plugins enable rabbitmq_management

# Acessar: http://localhost:15672
# Endpoints da API REST: http://localhost:15672/api
```

### Métricas Disponíveis na UI

```text
   ┌──────────────────────────────────────────────────────────────┐
   │         MANAGEMENT UI — VISÃO GERAL                          │
   │                                                              │
   │  Overview:                                                   │
   │  • Connections: 48       • Channels: 142                     │
   │  • Exchanges: 12         • Queues: 27                        │
   │  • Consumers: 89                                             │
   │                                                              │
   │  Message Rates:                                              │
   │  • Publish: 12.450/s                                         │
   │  • Deliver (ack): 12.387/s                                   │
   │  • Ack: 11.923/s                                             │
   │                                                              │
   │  Node Metrics (por nó):                                      │
   │  • RAM usado: 847 MB / 2 GB (42%)                            │
   │  • Disk: 14 GB livres (70%)                                  │
   │  • File descriptors: 423 / 65536                             │
   │  • Erlang processes: 2147 / 1.048.576                        │
   └──────────────────────────────────────────────────────────────┘
```

### API REST

```bash
# Listar filas com métricas
curl -s -u admin:admin http://localhost:15672/api/queues \
  | jq '.[] | {name, messages, consumers, message_stats}'

# Verificar saúde do cluster
curl -s -u admin:admin http://localhost:15672/api/healthchecks/node \
  | jq .

# Publicar mensagem via API (não recomendado para produção)
curl -s -u admin:admin \
  -H "Content-Type: application/json" \
  -X POST http://localhost:15672/api/exchanges/%2F/amq.default/publish \
  -d '{"routing_key":"pedidos","payload":"teste","payload_encoding":"string","properties":{}}'
```

---

## Prometheus e Grafana

### Habilitando o Plugin Prometheus

```bash
rabbitmq-plugins enable rabbitmq_prometheus
# Métricas expostas em: http://localhost:15692/metrics
```

### ServiceMonitor para Kubernetes

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: rabbitmq-monitor
  namespace: monitoring
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: rabbitmq
  namespaceSelector:
    matchNames:
      - mensageria
  endpoints:
    - port: prometheus
      path: /metrics
      interval: 15s
```

### Métricas-Chave do RabbitMQ no Prometheus

| Métrica | Descrição | Alerta típico |
|---------|-----------|--------------|
| `rabbitmq_queue_messages` | Total de mensagens na fila | > 10.000 por > 5min |
| `rabbitmq_queue_messages_ready` | Mensagens aguardando consumer | Crescendo sem consumers |
| `rabbitmq_queue_messages_unacked` | Mensagens entregues não confirmadas | > prefetch × consumers |
| `rabbitmq_queue_consumers` | Número de consumers ativos | = 0 em fila crítica |
| `rabbitmq_connections` | Conexões TCP ativas | Crescimento anormal |
| `rabbitmq_node_mem_used` | RAM usada pelo broker | > 70% do limite |
| `rabbitmq_node_disk_free` | Espaço livre em disco | < 2× o limite configurado |
| `rabbitmq_channel_messages_published_total` | Total de mensagens publicadas (counter) | Queda inesperada |
| `rabbitmq_channel_messages_delivered_ack_total` | Total entregues com ACK | Queda ou divergência com publish |

---

## Alertas no Alertmanager

```yaml
# prometheus-alerts.yaml
groups:
  - name: rabbitmq
    rules:
      - alert: RabbitMQFilaAcumulando
        expr: rabbitmq_queue_messages > 10000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Fila {{ $labels.queue }} acumulando mensagens"
          description: "{{ $value }} mensagens. Verificar consumers."

      - alert: RabbitMQSemConsumers
        expr: rabbitmq_queue_consumers == 0 and rabbitmq_queue_messages > 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Fila {{ $labels.queue }} sem consumers"

      - alert: RabbitMQMemoriaAlta
        expr: (rabbitmq_node_mem_used / rabbitmq_node_mem_limit) > 0.85
        for: 3m
        labels:
          severity: critical
        annotations:
          summary: "Nó {{ $labels.node }} com memória crítica"

      - alert: RabbitMQDLQCrescendo
        expr: rabbitmq_queue_messages{queue=~".*\\.dlq|.*\\.dlq"} > 100
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "DLQ {{ $labels.queue }} acumulando"

      - alert: RabbitMQNoDisco
        expr: rabbitmq_node_disk_free < 2147483648
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Nó {{ $labels.node }} com < 2GB de disco livre"
```

---

## Dashboard Grafana

Importe o dashboard oficial RabbitMQ (ID `10991`) ou configure painéis customizados:

```json
{
  "title": "RabbitMQ — Overview de Produção",
  "panels": [
    {
      "title": "Mensagens por Fila",
      "type": "timeseries",
      "targets": [
        {
          "expr": "rabbitmq_queue_messages{queue!~\".*amq.*\"}",
          "legendFormat": "{{ queue }}"
        }
      ]
    },
    {
      "title": "Taxa de Publish/Consume",
      "type": "timeseries",
      "targets": [
        {
          "expr": "rate(rabbitmq_channel_messages_published_total[1m])",
          "legendFormat": "published"
        },
        {
          "expr": "rate(rabbitmq_channel_messages_delivered_ack_total[1m])",
          "legendFormat": "delivered"
        }
      ]
    }
  ]
}
```

---

## Logging Estruturado

### Configuração do Log

```
# rabbitmq.conf
log.console = true
log.console.level = info
log.file = /var/log/rabbitmq/rabbitmq.log
log.file.level = info

# Formato JSON (RabbitMQ 3.11+)
log.console.formatter = json
```

```bash
# Verificar logs em tempo real
tail -f /var/log/rabbitmq/rabbitmq.log | jq .

# Filtrar erros
tail -f /var/log/rabbitmq/rabbitmq.log | jq 'select(.level == "error")'
```

### Logs Importantes para Monitorar

| Mensagem de Log | Significado |
|-----------------|------------|
| `node down: rabbit@node2` | Nó do cluster caiu — verificar urgente |
| `high memory alarm` | Broker atingiu o limite de memória — publicações bloqueadas |
| `low disk alarm` | Disco abaixo do limite — publicações serão bloqueadas |
| `connection closed` | Conexão de cliente perdida |
| `missed heartbeats` | Cliente não enviou heartbeat — conexão encerrada |
| `channel error` | Erro de protocolo AMQP no canal |

---

## Tracing com correlation-id

O RabbitMQ não implementa tracing distribuído nativamente, mas o padrão `correlation-id` nas propriedades da mensagem é a base para integração com OpenTelemetry:

```java
// Producer — propagar o trace context via headers
String traceId = tracer.currentSpan().context().traceId();
String spanId = tracer.currentSpan().context().spanId();

Map<String, Object> headers = new HashMap<>();
headers.put("X-B3-TraceId", traceId);
headers.put("X-B3-SpanId", spanId);
headers.put("X-B3-Sampled", "1");

AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
    .correlationId(UUID.randomUUID().toString())
    .messageId(UUID.randomUUID().toString())
    .headers(headers)
    .build();

channel.basicPublish("eventos", "pedido.criado", props, payload);
```

```java
// Consumer — extrair e continuar o trace
channel.basicConsume("pedidos", false, (tag, delivery) -> {
    Map<String, Object> headers = delivery.getProperties().getHeaders();
    String traceId = (String) headers.get("X-B3-TraceId");
    String correlationId = delivery.getProperties().getCorrelationId();

    // Iniciar span filho com o trace propagado
    Span span = tracer.nextSpan(extractB3Context(headers))
        .name("rabbitmq.consume")
        .tag("rabbitmq.queue", "pedidos")
        .tag("rabbitmq.correlation-id", correlationId)
        .start();

    try (Tracer.SpanInScope ws = tracer.withSpan(span)) {
        processarPedido(delivery.getBody());
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    } finally {
        span.end();
    }
}, tag -> {});
```

---

## Plugin Firehose (Rastreamento de Mensagens)

O plugin `rabbitmq_tracing` (Firehose) permite capturar cópias de mensagens publicadas e entregues numa fila especial — útil para debug em produção com cuidado:

```bash
# Habilitar firehose para um vhost
rabbitmqctl trace_on -p /

# Consumir mensagens rastreadas
# Firehose publica em: amq.rabbitmq.trace (exchange)
# com routing keys: publish.exchange_name e deliver.queue_name
```

> **Cuidado:** O Firehose duplica **todas** as mensagens e pode aumentar significativamente o consumo de recursos. Use apenas em janelas de debug curtas.

---

## Resumo

| Ferramenta | Finalidade | Porta |
|-----------|-----------|-------|
| **Management UI** | Visão geral, debug, gestão de filas | 15672 |
| **Management API** | Automação e scripts de monitoramento | 15672/api |
| **Plugin Prometheus** | Métricas para Alertmanager + Grafana | 15692 |
| **Grafana** | Visualização histórica de métricas | — |
| **Logging estruturado** | Auditoria e diagnóstico de erros | arquivo/console |
| **correlation-id** | Tracing distribuído de mensagens | — |
| **Firehose** | Captura de mensagens para debug | — |

---

[← Capítulo anterior](12-performance-tuning.md) | [Próximo capítulo →](14-spring-boot.md)
