[Próximo capítulo →](02-conceitos-fundamentais.md)

---

# Capítulo 1 — Introdução ao RabbitMQ

---

## O que é RabbitMQ

RabbitMQ é um message broker open-source, escrito em Erlang, que implementa o protocolo AMQP (Advanced Message Queuing Protocol). É um dos brokers de mensageria mais utilizados no mundo, especialmente em arquiteturas que exigem roteamento flexível, confirmação de entrega e alta disponibilidade.

Criado em 2007 pela Rabbit Technologies Ltd. e atualmente mantido pela VMware Tanzu (parte do Broadcom), o RabbitMQ suporta múltiplos protocolos (AMQP 0.9.1, AMQP 1.0, MQTT, STOMP) e possui um ecossistema maduro de plugins, ferramentas de monitoramento e integrações com linguagens e frameworks populares.

A característica central do RabbitMQ é o modelo **push**: o broker entrega mensagens ativamente para os consumers registrados, ao contrário de sistemas pull como o Kafka, onde os consumers buscam as mensagens. Isso o torna ideal para workloads onde latência baixa e entrega confiável são mais importantes do que throughput máximo.

---

## Protocolo AMQP 0.9.1

O AMQP (Advanced Message Queuing Protocol) 0.9.1 é o protocolo de nível de aplicação padrão do RabbitMQ. Ele define:

- **Conexões e canais:** Uma conexão TCP é multiplexada em múltiplos canais lógicos, reduzindo overhead.
- **Exchanges:** Pontos de roteamento que recebem mensagens dos producers.
- **Filas:** Buffers que armazenam mensagens até que um consumer as processe.
- **Bindings:** Regras que conectam exchanges a filas com base em routing keys ou headers.
- **Mensagens:** Unidade de dados com corpo (*payload*) e propriedades (content-type, priority, TTL etc.).
- **Confirmações:** Mecanismos de ack/nack tanto no publisher quanto no consumer.

O protocolo garante semântica de entrega *at-least-once* por padrão — com Publisher Confirms e Consumer Acknowledgements configurados corretamente.

---

## Casos de Uso Comuns

| Caso de Uso | Como o RabbitMQ ajuda |
|-------------|----------------------|
| **Desacoplamento de microsserviços** | Producers e consumers evoluem independentemente |
| **Processamento assíncrono** | Filas absorvem picos de carga — processamento em background |
| **Retry e resiliência** | DLX + TTL permitem estratégias de retry sem código adicional |
| **Distribuição de tarefas (work queues)** | Múltiplos workers consomem de uma fila em round-robin |
| **Notificações e eventos** | Fanout Exchange distribui para múltiplos subscribers |
| **RPC assíncrono** | Padrão request/reply com reply-to e correlation-id |
| **Integração entre sistemas heterogêneos** | Suporte a AMQP, MQTT, STOMP — conecta dispositivos IoT, backends e mobile |
| **Auditoria e logging** | Fanout copia todas as mensagens para fila de auditoria |

---

## Arquitetura Geral

```text
   ┌──────────────────────────────────────────────────────────────────┐
   │                  ARQUITETURA DO RABBITMQ                         │
   │                                                                  │
   │   Producer                                                       │
   │   ┌──────────┐    AMQP connection (TCP + channels)               │
   │   │  App A   │══════════════════════════════════╗                │
   │   └──────────┘                                  ║                │
   │                                                 ▼                │
   │   Producer                          ┌───────────────────────┐    │
   │   ┌──────────┐                      │      RabbitMQ Broker  │    │
   │   │  App B   │══════════════════════►                        │    │
   │   └──────────┘                      │  ┌────────────────┐   │    │
   │                                     │  │    Exchange    │   │    │
   │                                     │  │  (roteamento)  │   │    │
   │                                     │  └───────┬────────┘   │    │
   │                                     │          │ binding     │    │
   │                                     │  ┌───────▼────────┐   │    │
   │                                     │  │     Queue      │   │    │
   │                                     │  │   (buffer)     │   │    │
   │                                     │  └───────┬────────┘   │    │
   │                                     └──────────┼────────────┘    │
   │                                                ║                 │
   │   Consumer                                     ║ AMQP push       │
   │   ┌──────────┐                                 ▼                 │
   │   │  App C   │◄════════════════════════════════╝                 │
   │   └──────────┘                                                   │
   │                                                                  │
   │   Consumer                                                       │
   │   ┌──────────┐                                                   │
   │   │  App D   │◄════════════════════════════════╗ (mesma fila)    │
   │   └──────────┘                                 ║                 │
   └──────────────────────────────────────────────────────────────────┘
```

### Componentes Centrais

| Componente | Papel |
|------------|-------|
| **Producer** | Publica mensagens para uma Exchange |
| **Exchange** | Roteia mensagens para filas com base em regras (binding + routing key) |
| **Queue** | Armazena mensagens até que um consumer as processe |
| **Binding** | Regra que conecta Exchange → Queue |
| **Consumer** | Assina uma fila e recebe mensagens via push |
| **Channel** | Canal lógico multiplexado sobre uma conexão TCP |
| **Virtual Host (vhost)** | Namespace lógico de isolamento dentro do broker |

---

## RabbitMQ vs Kafka: Quando Escolher Cada Um

Uma dúvida frequente. A escolha depende do caso de uso:

| Critério | **RabbitMQ** | **Apache Kafka** |
|----------|-------------|-----------------|
| **Modelo** | Push (broker entrega) | Pull (consumer busca) |
| **Ordenamento** | Por fila | Por partição |
| **Retenção** | Mensagem removida após ACK | Log persistente (retention period) |
| **Throughput** | Alto (até centenas de milhares/s) | Muito alto (milhões/s) |
| **Latência** | Muito baixa (< 1ms) | Baixa (ms) |
| **Roteamento** | Flexível (Direct, Topic, Fanout, Headers) | Por tópico + partição |
| **Protokolo** | AMQP 0.9.1 | Protocolo proprietário |
| **Replay** | Não (por padrão) | Sim — reprocessamento de eventos |
| **Casos de uso** | Task queues, RPC, notificações, retry | Event sourcing, streaming, analytics |

**Escolha RabbitMQ quando:** O roteamento flexível é importante, a latência é crítica, você precisa de retry/DLX nativo, ou a equipe precisa de gestão operacional simples.

**Escolha Kafka quando:** Você precisa de replay de eventos, throughput muito alto, processamento de streams ou event sourcing.

---

## Instalação Rápida com Docker

```yaml
# docker-compose.yml
services:
  rabbitmq:
    image: rabbitmq:3.13-management
    container_name: rabbitmq
    ports:
      - "5672:5672"    # AMQP
      - "15672:15672"  # Management UI
    environment:
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: admin
      RABBITMQ_DEFAULT_VHOST: /
    volumes:
      - rabbitmq_data:/var/lib/rabbitmq
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "check_port_connectivity"]
      interval: 10s
      timeout: 5s
      retries: 5

volumes:
  rabbitmq_data:
```

```bash
docker-compose up -d

# Management UI disponível em:
# http://localhost:15672 — user: admin / pass: admin
```

---

## Resumo

| Conceito | Definição rápida |
|----------|-----------------|
| **RabbitMQ** | Message broker AMQP open-source, escrito em Erlang |
| **AMQP 0.9.1** | Protocolo de mensageria com exchanges, filas, bindings e confirmações |
| **Exchange** | Roteia mensagens para filas com base em binding rules |
| **Queue** | Buffer persistente ou transitório de mensagens |
| **Consumer** | Aplicação que recebe mensagens da fila via push |
| **Vhost** | Namespace de isolamento dentro do broker |

---

[Próximo capítulo →](02-conceitos-fundamentais.md)
