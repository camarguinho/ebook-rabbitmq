[← Capítulo anterior](13-observabilidade.md) | [Próximo capítulo →](15-padroes-mensageria.md)

---

# Capítulo 14 — Integração com Spring Boot

---

## Visão Geral do Ecossistema Spring AMQP

O **Spring AMQP** é a abstração oficial do Spring para trabalhar com RabbitMQ em Java. Ele fornece:

- **`RabbitTemplate`:** Envio de mensagens com auto-conversão e Publisher Confirms.
- **`@RabbitListener`:** Consumers declarativos com tratamento de erros integrado.
- **`RabbitAdmin`:** Declaração programática de exchanges, filas e bindings na inicialização.
- **`SimpleMessageListenerContainer` / `DirectMessageListenerContainer`:** Gestão de ciclo de vida dos consumers.

```xml
<!-- pom.xml -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-amqp</artifactId>
</dependency>
```

---

## Configuração Básica (application.yml)

```yaml
spring:
  rabbitmq:
    host: localhost
    port: 5672
    username: admin
    password: admin
    virtual-host: /
    connection-timeout: 5s
    requested-heartbeat: 30s

    # Publisher Confirms
    publisher-confirm-type: correlated
    publisher-returns: true

    # TLS
    # ssl:
    #   enabled: true
    #   key-store: classpath:keystore.jks
    #   key-store-password: changeit
    #   trust-store: classpath:truststore.jks
    #   trust-store-password: changeit

    listener:
      simple:
        acknowledge-mode: manual
        prefetch: 10
        retry:
          enabled: true
          initial-interval: 1s
          max-attempts: 3
          multiplier: 2.0
          max-interval: 10s
        default-requeue-rejected: false
```

---

## Declaração de Infraestrutura (RabbitAdmin)

```java
@Configuration
public class RabbitMQConfig {

    public static final String EXCHANGE_EVENTOS   = "eventos";
    public static final String QUEUE_PEDIDOS      = "pedidos";
    public static final String QUEUE_PEDIDOS_DLQ  = "pedidos.dlq";
    public static final String DLX                = "dlx";
    public static final String ROUTING_PEDIDO     = "pedido.criado";

    // Exchanges
    @Bean
    public DirectExchange eventoExchange() {
        return ExchangeBuilder.directExchange(EXCHANGE_EVENTOS)
            .durable(true).build();
    }

    @Bean
    public DirectExchange dlxExchange() {
        return ExchangeBuilder.directExchange(DLX).durable(true).build();
    }

    // Filas
    @Bean
    public Queue pedidosQueue() {
        return QueueBuilder.durable(QUEUE_PEDIDOS)
            .withArgument("x-dead-letter-exchange", DLX)
            .withArgument("x-dead-letter-routing-key", "pedido.failed")
            .withArgument("x-message-ttl", 60_000L)
            .quorum()
            .build();
    }

    @Bean
    public Queue pedidosDlq() {
        return QueueBuilder.durable(QUEUE_PEDIDOS_DLQ).build();
    }

    // Bindings
    @Bean
    public Binding pedidosBinding(Queue pedidosQueue, DirectExchange eventoExchange) {
        return BindingBuilder.bind(pedidosQueue)
            .to(eventoExchange)
            .with(ROUTING_PEDIDO);
    }

    @Bean
    public Binding dlqBinding(Queue pedidosDlq, DirectExchange dlxExchange) {
        return BindingBuilder.bind(pedidosDlq)
            .to(dlxExchange)
            .with("pedido.failed");
    }

    // Conversores de mensagem
    @Bean
    public MessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                          MessageConverter messageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter);
        template.setMandatory(true);

        // Publisher Returns
        template.setReturnsCallback(returned ->
            log.warn("Mensagem devolvida: exchange={}, routingKey={}, replyText={}",
                returned.getExchange(), returned.getRoutingKey(), returned.getReplyText())
        );

        return template;
    }
}
```

---

## Enviando Mensagens com RabbitTemplate

```java
@Service
@RequiredArgsConstructor
public class PedidoProducer {

    private final RabbitTemplate rabbitTemplate;

    public void publicarPedidoCriado(PedidoEvent evento) {
        rabbitTemplate.convertAndSend(
            RabbitMQConfig.EXCHANGE_EVENTOS,
            RabbitMQConfig.ROUTING_PEDIDO,
            evento,
            message -> {
                message.getMessageProperties().setCorrelationId(
                    UUID.randomUUID().toString()
                );
                message.getMessageProperties().setMessageId(
                    evento.getId().toString()
                );
                return message;
            }
        );
    }

    // Envio com Publisher Confirms (para garantias de entrega)
    public boolean publicarComConfirmacao(PedidoEvent evento) {
        CorrelationData correlation = new CorrelationData(UUID.randomUUID().toString());

        rabbitTemplate.convertAndSend(
            RabbitMQConfig.EXCHANGE_EVENTOS,
            RabbitMQConfig.ROUTING_PEDIDO,
            evento,
            correlation
        );

        try {
            CorrelationData.Confirm confirm = correlation.getFuture().get(5, TimeUnit.SECONDS);
            if (confirm.isAck()) {
                log.info("Mensagem confirmada pelo broker");
                return true;
            } else {
                log.error("Broker recusou a mensagem: {}", confirm.getReason());
                return false;
            }
        } catch (TimeoutException e) {
            log.error("Timeout aguardando confirmação do broker");
            return false;
        }
    }
}
```

---

## Consumindo com @RabbitListener

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class PedidoConsumer {

    private final PedidoService pedidoService;

    @RabbitListener(
        queues = RabbitMQConfig.QUEUE_PEDIDOS,
        ackMode = "MANUAL",
        concurrency = "3-10"  // min 3, max 10 consumers
    )
    public void processar(
            @Payload PedidoEvent evento,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag,
            @Header(value = "x-retry-count", required = false) Integer retryCount,
            Channel channel) throws IOException {

        log.info("Processando pedido: id={}, tentativa={}", evento.getId(),
            retryCount != null ? retryCount : 0);

        try {
            pedidoService.processar(evento);
            channel.basicAck(deliveryTag, false);
            log.info("Pedido {} processado com sucesso", evento.getId());

        } catch (BusinessException e) {
            log.error("Erro de negócio irrecuperável: {}", e.getMessage());
            channel.basicNack(deliveryTag, false, false); // → DLX

        } catch (TransientException e) {
            log.warn("Erro transiente, recolocando na fila: {}", e.getMessage());
            channel.basicNack(deliveryTag, false, true); // → volta para a fila
        }
    }

    // Consumer da DLQ para análise
    @RabbitListener(queues = RabbitMQConfig.QUEUE_PEDIDOS_DLQ)
    public void processarDlq(
            @Payload Message mensagem,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag,
            Channel channel) throws IOException {

        Map<String, Object> headers = mensagem.getMessageProperties().getHeaders();
        log.error("Mensagem na DLQ — headers: {}, payload: {}",
            headers, new String(mensagem.getBody()));

        // Alertar equipe, salvar no banco para reprocessamento manual
        channel.basicAck(deliveryTag, false);
    }
}
```

---

## Retry com Spring Retry

O Spring AMQP integra nativamente com Spring Retry para retry automático sem código explícito de NACK:

```yaml
# application.yml
spring:
  rabbitmq:
    listener:
      simple:
        acknowledge-mode: auto  # Spring gerencia ACK/NACK automaticamente
        retry:
          enabled: true
          initial-interval: 1000   # 1 segundo
          max-attempts: 3
          multiplier: 2.0          # backoff exponencial: 1s, 2s, 4s
          max-interval: 10000      # máximo 10 segundos
        default-requeue-rejected: false  # após retries esgotados → DLX
```

```java
// Bean customizado para erro após retries esgotados
@Bean
public MessageRecoverer messageRecoverer(RabbitTemplate rabbitTemplate) {
    return new RepublishMessageRecoverer(
        rabbitTemplate,
        RabbitMQConfig.DLX,    // exchange de destino após falhas
        "pedido.failed"         // routing key
    );
}
```

---

## Batching de Mensagens

Para alto throughput, envie mensagens em lotes:

```java
@Configuration
public class BatchConfig {

    @Bean
    public BatchingStrategy batchingStrategy() {
        // Agrupa até 100 mensagens ou 64KB por lote, com timeout de 50ms
        return new SimpleBatchingStrategy(100, 64 * 1024, 50);
    }

    @Bean
    public TaskScheduler taskScheduler() {
        return new ThreadPoolTaskScheduler();
    }

    @Bean
    public RabbitTemplate batchingRabbitTemplate(ConnectionFactory connectionFactory,
                                                   BatchingStrategy batchingStrategy,
                                                   TaskScheduler taskScheduler,
                                                   MessageConverter converter) {
        BatchingRabbitTemplate template = new BatchingRabbitTemplate(
            connectionFactory, batchingStrategy, taskScheduler);
        template.setMessageConverter(converter);
        return template;
    }
}
```

```java
// Consumer de lotes
@RabbitListener(queues = "pedidos-batch")
public void processarLote(@Payload List<PedidoEvent> eventos,
                           Channel channel,
                           @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
    log.info("Processando lote de {} pedidos", eventos.size());
    pedidoService.processarTodos(eventos);
    channel.basicAck(tag, true); // ACK múltiplo para todo o lote
}
```

---

## Configuração Avançada do Container

```java
@Bean
public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
        ConnectionFactory connectionFactory,
        MessageConverter messageConverter) {

    SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
    factory.setConnectionFactory(connectionFactory);
    factory.setMessageConverter(messageConverter);
    factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
    factory.setPrefetchCount(50);
    factory.setConcurrentConsumers(3);
    factory.setMaxConcurrentConsumers(10);
    factory.setDefaultRequeueRejected(false);

    // Retry com backoff exponencial
    RetryInterceptorBuilder<?> builder = RetryInterceptorBuilder.stateless()
        .maxAttempts(3)
        .backOffOptions(1000, 2.0, 10000);
    factory.setAdviceChain(builder.build());

    return factory;
}
```

---

## Resumo

| Componente Spring AMQP | Função |
|-----------------------|--------|
| `RabbitTemplate` | Envio de mensagens com conversão automática |
| `@RabbitListener` | Consumer declarativo com gerenciamento de ciclo de vida |
| `RabbitAdmin` | Declaração automática de exchanges, filas, bindings |
| `Jackson2JsonMessageConverter` | Serialização/desserialização JSON automática |
| `SimpleRabbitListenerContainerFactory` | Configuração de prefetch, concorrência, retry |
| `RepublishMessageRecoverer` | Encaminha para DLX após retries esgotados |
| `BatchingRabbitTemplate` | Envio em lotes para alta performance |
| `CorrelationData` | Publisher Confirms com rastreamento por mensagem |

---

[← Capítulo anterior](13-observabilidade.md) | [Próximo capítulo →](15-padroes-mensageria.md)
