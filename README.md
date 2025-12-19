# 🍃 Kafka Message Broker – Spring Boot HA Demo

![Java](https://img.shields.io/badge/Java-21-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.x-brightgreen)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.6-black)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)

Dự án demo khả năng **High Availability (HA)** của Apache Kafka kết hợp với Spring Boot. Hệ thống bao gồm Producer và Consumer trao đổi dữ liệu JSON thông qua một Kafka Cluster gồm **3 Brokers**.

---

## 🚀 Tính năng chính

1.  **Spring Boot Producer**: Gửi dữ liệu `User` (JSON) định kỳ mỗi 3 giây.
2.  **Spring Boot Consumer**: Lắng nghe và xử lý dữ liệu từ topic.
3.  **Kafka Cluster**: Cấu hình 3 Broker hoạt động song song.
4.  **High Availability**: Demo khả năng chịu lỗi (Failover) khi một Broker Leader bị tắt, hệ thống vẫn hoạt động bình thường.

---

## 🛠 Công nghệ sử dụng

* **Ngôn ngữ**: Java 21
* **Framework**: Spring Boot 3.x, Spring Kafka
* **Infrastructure**: Docker, Docker Compose
* **Data Format**: JSON (Serializer/Deserializer)

---

## 🚀 Cài đặt và Chạy


### 1. Khởi động Kafka Cluster

```bash
docker-compose up -d
```

Chờ đợi các container khởi động hoàn tất (khoảng 30-60 giây).

### 2. Kiểm tra Kafka Cluster

```bash
# Kiểm tra các container đang chạy
docker-compose ps

# Kiểm tra topic
docker-compose exec kafka1 kafka-topics --list --bootstrap-server kafka1:9092
```

### 4. Chạy Producer

```bash
cd kafka-producer
mvn spring-boot:run
```

### 5. Chạy Consumer (trong terminal khác)

```bash
cd kafka-consumer
mvn spring-boot:run
```

## Cách tiến hành 
### Tạo Topic

```bash
docker-compose exec kafka1 kafka-topics \
  --create \
  --topic user-topic \
  --bootstrap-server kafka1:9092 \
  --replication-factor 3 \
  --partitions 1
```

### Kiểm tra Message

```bash
# Xem consumer group
docker-compose exec kafka1 kafka-consumer-groups \
  --bootstrap-server kafka1:9092 \
  --group user-group-1 \
  --describe
```

### Xem Logs

```bash
# Logs của producer
docker-compose logs -f message-broker-kafka-producer

# Logs của consumer
docker-compose logs -f message-broker-kafka-consumer
```

## Thực hành 
<img width="560" height="101" alt="image" src="https://github.com/user-attachments/assets/208144ec-ea72-4b5b-8288-a18e9127fa56" />

<img width="1123" height="57" alt="image" src="https://github.com/user-attachments/assets/bb543b74-680e-409d-a3ec-d48eeeab18a8" />

<img width="926" height="227" alt="image" src="https://github.com/user-attachments/assets/69f1922d-1bc4-4d04-b627-c3b0451aaddb" />



