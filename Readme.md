# **Kafka Streams Fraud Detection System**

 **Apache Kafka Streams** using a **real-time fraud detection system** built with **Spring Boot**, **Kafka**, and **Kafka Streams**.

* Kafka Streams **introduction**
* Real-time **fraud detection project**
* **Serialization / Deserialization (SerDes)** concepts
* Architecture, setup, flow, and future enhancements

---

# 🚀 **1. What Is Kafka Streams?**

Kafka Streams is a **Java library** built on top of Apache Kafka for building **real-time, fault-tolerant, scalable**, event-driven applications.

Instead of only producing/consuming messages, Kafka Streams helps you:

* Process data **as it arrives**
* Maintain **state** (counts, windows, aggregations)
* Build real-time dashboards
* Perform joins, transformations, enrichments, etc.

### 🧩 How Kafka Works in Microservices

1. **Producers** → publish events to Kafka topics
2. **Consumers** → read and process events

But simple consumers are **stateless** and cannot easily aggregate or remember past events.

### 💡 Example: Delivery Progress Dashboard (Swiggy / Zomato)

Events:

* `order_accepted`
* `picked_up`
* `delivered`

To show *live status* like "active orders" or "delayed orders", you need **state + real-time processing** — a normal consumer cannot do this reliably.

### That’s where **Kafka Streams** helps.

It solves:

* ❌ State management
* ❌ Threading / scaling
* ❌ Offset handling
* ❌ Fault tolerance
* ❌ Aggregations & windows

With Kafka Streams, all of this becomes:

✔ Built-in
✔ Distributed automatically
✔ Exactly-once
✔ Declarative with simple DSL

---

# 🎯 **2. Why Use Kafka Streams Instead of Plain Consumers?**

| Feature                 | Plain Consumer | Kafka Streams         |
| ----------------------- | -------------- | --------------------- |
| Fault tolerance         | ❌ Manual       | ✅ Automatic (RocksDB) |
| State management        | ❌ None         | ✅ Built-in            |
| Exactly-once semantics  | ❌ Hard         | ✅ Native              |
| Scalability             | Manual         | Automatic             |
| DSL for transformations | ❌ No           | ✅ Yes                 |
| Windows / Aggregations  | Difficult      | Easy                  |

Kafka Streams is **built for real-time systems**.

---

# 🔍 **3. Fraud Detection Example (Core Project)**

This project demonstrates how to detect suspicious banking transactions in real time.

### Flow:

```
Producer → Kafka Topic → Kafka Streams → Fraud Alerts Topic → Consumers
```

### Rules (Simple)

Any transaction with:

```
amount > 10,000 → SUSPICIOUS
```

You can later enhance logic (machine learning, heuristics, etc.).

---

# 🏗️ **4. Architecture Overview**

```
        +---------------------+          +----------------------+
        | Producer (Spring)   |          |  Kafka Streams App   |
        +----------+----------+          +-----------+----------+
                   |                                 |
                   v                                 v
        +----------------------+         +-----------------------+
        | Topic: transactions  |  --->   | Topic: fraud_alert    |
        +----------------------+         +-----------------------+
                                                      |
                                                      v
                                   +----------------------------------+
                                   | SMS/Email Alerts / Account Lock |
                                   +----------------------------------+
```
![img_3.png](img_3.png)
---

# ⚙️ **5. Technologies Used**

* Spring Boot
* Apache Kafka
* Kafka Streams
* Spring Kafka / Kafka Streams Binder
* Java 17+
* Maven
* Swagger UI
* Lombok

---

# 🔄 **6. Project Flow Explained**

### **Step 1 — Producer sends events**

The Producer API generates fake transactions:

```json
{
  "transactionId": "TXN-87487484",
  "amount": 14500
}
```

### **Step 2 — Kafka Streams processes events**

1. Reads messages from `transactions`
2. Deserializes JSON → Transaction object
3. Filters suspicious amounts
4. Writes to `fraud_alert`

### **Step 3 — Downstream services**

* Notification service
* Account lock service
* Fraud investigation workflow

---

# 🧵 **7. Serialization & Deserialization (SerDes)**

In earlier examples, everything was handled as **strings**.

But in real applications, we want to send **objects**.

Kafka Streams uses **SerDes**:

* **Serializer** → Convert object → bytes
* **Deserializer** → Convert bytes → object

You must configure SerDes correctly, otherwise your app fails at runtime.

Kafka provides:

* StringSerde
* LongSerde
* IntegerSerde
* DoubleSerde

But for custom objects (like `Transaction`), you need custom:

* JSON Serializer
* JSON Deserializer
* or Avro/Protobuf via Schema Registry

Example SerDe config:

```java
props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, JsonSerde.class);
```

SerDe is the foundation for:

* JSON objects
* Avro schemas
* POJO streaming
* Kafka Schema Registry

---

# 🧩 **8. Kafka Streams Logic (Simplified)**

```java
@Bean
public KStream<String, String> fraudDetectStream(StreamsBuilder builder) {

    KStream<String, String> transactionStream =
            builder.stream("transactions");

    KStream<String, String> fraudTransactions =
            transactionStream.filter((key, value) -> isSuspicious(value));

    fraudTransactions.to("fraud_alert");

    return transactionStream;
}
```

Helper:

```java
private boolean isSuspicious(String json) {
    ObjectMapper mapper = new ObjectMapper();
    Transaction txn = mapper.readValue(json, Transaction.class);
    return txn.getAmount() > 10000;
}
```

---

# 🛠️ **9. Setup & Installation**

## **Start Kafka & Zookeeper**

```bash
zookeeper-server-start.sh config/zookeeper.properties
kafka-server-start.sh config/server.properties
```

## **Run Application**

```bash
mvn spring-boot:run
```

Swagger UI:

```
http://localhost:8080/swagger-ui.html
```

---

# 📁 **10. Project Structure**

```
src/main/java
├── config
│   └── KafkaConfig.java
│   └── KafkaStreamsConfig.java
├── controller
│   └── TransactionController.java
├── stream
│   └── FraudDetectionStream.java
├── model
│   └── Transaction.java
```

---

# 📊 **11. Logs Example**

```
WARN Fraud Alert -> TxnID: TXN-2384723, Amount: 15500
WARN Fraud Alert -> TxnID: TXN-9837423, Amount: 20999
WARN Fraud Alert -> TxnID: TXN-1234567, Amount: 30000
```

---

# 🧪 **12. Validate Using Kafka Offset Explorer**

Verify:

* `transactions` → all events
* `fraud_alert` → only suspicious events

Distributed evenly across partitions.

---

# 🏁 **14. Conclusion**

This project demonstrates real-time stream processing using Kafka Streams with:

* Real events
* Real filtering logic
* Real-time output
* Scalable architecture

Kafka Streams makes it easy to build **production-grade, stateful, fault-tolerant streaming pipelines** with minimal code.



