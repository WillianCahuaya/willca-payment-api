# Apache Kafka — Comandos de Operación

Comandos utilizados para administrar, probar y diagnosticar Apache Kafka y MongoDB en el entorno local mediante Docker.

---

## Topics

### Listar Topics

Muestra todos los topics disponibles en Kafka.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --list

### Crear Topic

Crea un topic con 3 particiones y factor de replicación 1.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create \
    --topic payment-events-json \
    --partitions 3 \
    --replication-factor 1

### Aumentar Particiones

Aumenta el número de particiones de un topic.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --alter \
    --topic payment-events-json \
    --partitions 3

> Kafka permite aumentar las particiones, pero no reducirlas.

### Eliminar Topic

    docker exec -it willca-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --delete \
    --topic payment-events-json-dlt

---

## Consumer Groups

### Consultar Consumer Group

Muestra información del Consumer Group `payment-api`.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe \
    --group payment-api

Permite consultar:

- Topic
- Partition
- Current Offset
- End Offset
- Lag
- Consumer

### Ver Consumers Registrados

Muestra los consumers actualmente registrados en el grupo.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe \
    --group payment-api \
    --members

### Consultar una Partition Específica

Filtra la información del topic `payment-events-json` y partition `1`.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --group payment-api \
    --describe \
    | grep "payment-events-json 1"

### Consultar Offset y Lag

Muestra Topic, Partition, Current Offset, End Offset y Lag.

    printf "%-25s %-10s %-15s %-15s %-5s\n" \
    "TOPIC" "PARTITION" "CURRENT" "END" "LAG"

    docker exec -it willca-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --group payment-api \
    --describe \
    | awk '$2=="payment-events-json" && $3=="1" {
    printf "%-25s %-10s %-15s %-15s %-5s\n",
    $2, $3, $4, $5, $6
    }'

Conceptos:

    CURRENT → Offset actualmente consumido
    END     → Último offset disponible
    LAG     → Mensajes pendientes de consumir

---

## Dead Letter Topic (DLT)

### Consumir Mensajes del DLT

Permite inspeccionar los mensajes enviados al Dead Letter Topic.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic payment-events-json-dlt \
    --from-beginning

Flujo:

    payment-events-json
            │
            ▼
    PaymentProcessingConsumer
            │
            ├── SUCCESS ──► Continúa el flujo
            │
            └── ERROR
                 │
                 ▼
               RETRY
                 │
                 └── ERROR
                      │
                      ▼
            payment-events-json-dlt
                      │
                      ▼
                 DltConsumer

---

## Producer y Consumer de Prueba

### Producer de Consola

Permite enviar mensajes manualmente a un topic.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 \
    --topic payment-events-json

### Consumer de Consola

Permite consumir mensajes manualmente desde un topic.

    docker exec -it willca-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic payment-events-json \
    --from-beginning

---

## MongoDB

### Validar Conexión

Accede al contenedor de MongoDB.

    docker exec -it willca-mongodb mongosh \
    -u admin \
    -p 12345 \
    --authenticationDatabase admin

Dentro de `mongosh`:

    db.runCommand({ connectionStatus: 1 })

Permite verificar el estado de la conexión y autenticación.

---

# Arquitectura Kafka del Proyecto

## Topics

    payment-events-json
    payment-processed-events-json
    payment-notification-events-json
    payment-events-json-dlt

## Consumer Groups

    payment-api
    payment-notification-api
    payment-notification-sms-api
    payment-notification-email-api
    payment-dlt-api

## Flujo Principal

    HTTP
     │
     ▼
    PaymentController
     │
     ▼
    PaymentService
     │
     ├──► MongoDB
     │
     └──► PaymentProducer
              │
              ▼
       payment-events-json
              │
              ▼
       PaymentProcessingConsumer
              │
              ▼
       payment-processed-events-json
              │
              ▼
       NotificationConsumer
              │
              ▼
       payment-notification-events-json
              │
              ├──────────────► SmsNotificationConsumer
              │
              └──────────────► EmailNotificationConsumer

## Flujo de Error

    PaymentProcessingConsumer
              │
              ▼
           ERROR
              │
              ▼
           ROLLBACK
              │
              ▼
            RETRY
              │
              ├── SUCCESS ──► Continúa el flujo
              │
              └── ERROR
                   │
                   ▼
          payment-events-json-dlt
                   │
                   ▼
              DltConsumer

---

## Topics del Proyecto

| Topic | Propósito |
|---|---|
| `payment-events-json` | PaymentCreatedEvent |
| `payment-processed-events-json` | PaymentProcessedEvent |
| `payment-notification-events-json` | PaymentNotificationRequestedEvent |
| `payment-events-json-dlt` | Eventos que agotaron los reintentos |

---

## Consumer Groups del Proyecto

| Consumer | Consumer Group |
|---|---|
| PaymentProcessingConsumer | `payment-api` |
| NotificationConsumer | `payment-notification-api` |
| SmsNotificationConsumer | `payment-notification-sms-api` |
| EmailNotificationConsumer | `payment-notification-email-api` |
| DltConsumer | `payment-dlt-api` |

---

## Flujo Completo

                         HTTP
                          │
                          ▼
                ┌──────────────────┐
                │ PaymentController │
                └────────┬─────────┘
                         │
                         ▼
                ┌──────────────────┐
                │  PaymentService  │
                └───────┬──────────┘
                        │
                  ┌─────┴─────┐
                  │           │
                  ▼           ▼
              MongoDB      Producer
                              │
                              ▼
                    payment-events-json
                              │
                              ▼
              PaymentProcessingConsumer
                     Group: payment-api
                              │
                         ┌────┴────┐
                         │         │
                      SUCCESS     ERROR
                         │         │
                         │      ROLLBACK
                         │         │
                         │       RETRY
                         │         │
                         │    ┌────┴────┐
                         │    │         │
                         │ SUCCESS    ERROR
                         │    │         │
                         │    │         ▼
                         │    │   payment-events-json-dlt
                         │    │         │
                         │    │         ▼
                         │    │    DltConsumer
                         │    │    Group:
                         │    │    payment-dlt-api
                         │    │
                         ▼    │
              payment-processed-events-json
                         │
                         ▼
                 NotificationConsumer
                 Group: payment-notification-api
                         │
                         ▼
              payment-notification-events-json
                         │
                    ┌────┴────┐
                    │         │
                    ▼         ▼
          SmsNotification   EmailNotification
             Consumer          Consumer
                 │                 │
          Group:             Group:
          payment-            payment-
          notification-      notification-
          sms-api             email-api