## Message Broker Kafka – Spring Boot Producer & Consumer

### 1. Mô tả bài toán

- **Mục tiêu**:
  - Tạo **2 ứng dụng Spring Boot** (producer và consumer) trao đổi dữ liệu **JSON** qua **Kafka**.
  - Nâng cấp Kafka thành **cluster 3 broker**.
  - Kiểm tra **leader** trong cụm, sau đó **dừng broker leader** và kiểm tra hệ thống có còn hoạt động bình thường (high availability).

- **Thư mục chính**:
  - `kafka-producer`: Ứng dụng Spring Boot gửi dữ liệu `User` dạng JSON lên Kafka.
  - `kafka-consumer`: Ứng dụng Spring Boot nhận dữ liệu `User` từ Kafka.
  - `docker-compose.yml`: Khởi động Kafka cluster gồm 3 broker + Zookeeper.

### 2. Công nghệ sử dụng

- Java 21
- Spring Boot 3.x
- Spring Kafka
- Docker, Docker Compose

### 3. Cấu trúc project (tóm tắt)

- **Producer** (`kafka-producer`)
  - `KafkaProducerApplication`: class main Spring Boot.
  - `com.example.producer.ProducerService`:
    - Có `@Service` và `@EnableScheduling`.
    - Mỗi **3 giây** tạo một `User` mới và gửi vào topic `user-topic`:
      - Key: `String`.
      - Value: `User` (record) → được serialize thành JSON.
  - `com.example.producer.User`: `record User(int id, String name, String email)`.
  - `src/main/resources/application.yml`:
    - `spring.kafka.bootstrap-servers: localhost:19091,localhost:19092,localhost:19093`
    - Cấu hình `JsonSerializer` cho value.

- **Consumer** (`kafka-consumer`)
  - `KafkaConsumerApplication`: class main Spring Boot.
  - `com.example.consumer.ConsumerService`:
    - Có `@Service`.
    - `@KafkaListener(topics = "user-topic", groupId = "user-group-1")`.
    - Nhận `User` (đã được parse từ JSON), in log: `"<- Received user: ..."`.
  - `com.example.consumer.User`: `record User(int id, String name, String email)`.
  - `src/main/resources/application.yml`:
    - `server.port: 8081`
    - `spring.kafka.bootstrap-servers: localhost:19091,localhost:19092,localhost:19093`
    - `JsonDeserializer` + `spring.json.value.default.type: com.example.consumer.User`.

### 4. Khởi động Kafka cluster 3 broker

Trong thư mục gốc project (`message-broker-kafka`):

```bash
docker-compose up -d
```

File `docker-compose.yml` tạo:

- 1 container **Zookeeper**.
- 3 container Kafka: `kafka1`, `kafka2`, `kafka3` với:
  - `kafka1`: `EXTERNAL://localhost:19091`
  - `kafka2`: `EXTERNAL://localhost:19092`
  - `kafka3`: `EXTERNAL://localhost:19093`

Các broker dùng `INTERNAL` listener để giao tiếp trong cluster và `EXTERNAL` cho Spring Boot kết nối từ ngoài.

### 5. Tạo topic với replication factor = 3

Để thể hiện rõ tính năng high availability, tạo topic `user-topic` với replication factor = 3.

1. Vào 1 broker, ví dụ `kafka1`:

```bash
docker exec -it kafka1 bash
```

2. Tạo topic:

```bash
kafka-topics --create \
  --bootstrap-server kafka1:9092 \
  --replication-factor 3 \
  --partitions 3 \
  --topic user-topic
```

3. Kiểm tra thông tin topic:

```bash
kafka-topics --describe --bootstrap-server kafka1:9092 --topic user-topic
```

Kết quả hiển thị sẽ có:

- `PartitionCount: 3`
- `ReplicationFactor: 3`
- Mỗi partition có một `Leader` và danh sách `Replicas` gồm 3 broker.

### 6. Chạy các ứng dụng Spring Boot

> Yêu cầu: đảm bảo Docker/Kafka cluster đã chạy thành công trước khi start ứng dụng.

#### 6.1. Chạy Consumer

Mặc định consumer chạy ở port `8081`. Nếu port này đã bị chiếm, có thể sửa trong `kafka-consumer/src/main/resources/application.yml`:

```yaml
server:
  port: 8081  # đổi thành 8082 nếu cần
```

Chạy:

```bash
cd kafka-consumer
.\mvnw spring-boot:run
```

#### 6.2. Chạy Producer

Trong terminal khác:

```bash
cd kafka-producer
.\mvnw spring-boot:run
```

Nếu mọi thứ đúng, log hiển thị:

- Producer (mỗi 3 giây):
  - `-> Sent user: User 1`
  - `-> Sent user: User 2`
- Consumer:
  - `<- Received user: User 1 | Email: user1@example.com`
  - `<- Received user: User 2 | Email: user2@example.com`

### 7. Kiểm tra leader và thử dừng broker leader

#### 7.1. Xem broker nào là leader

Trong container `kafka1` (hoặc bất kỳ broker nào):

```bash
docker exec -it kafka1 bash
kafka-topics --describe --bootstrap-server kafka1:9092 --topic user-topic
```

Ví dụ output (minh họa):

```text
Topic: user-topic  PartitionCount: 3  ReplicationFactor: 3
  Partition: 0  Leader: 2  Replicas: 1,2,3  Isr: 1,2,3
  Partition: 1  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
  Partition: 2  Leader: 3  Replicas: 1,2,3  Isr: 1,2,3
```

- `Leader`: ID broker đang làm leader cho partition đó.
- `Replicas`: các broker chứa bản sao partition.
- `Isr` (in-sync replicas): các replica đang sync đầy đủ.

#### 7.2. Dừng broker leader và kiểm tra hệ thống

1. Xác định broker nào là leader (ví dụ leader của partition 0 là 2 → broker `kafka2`).  
2. Dừng broker leader, ví dụ:

```bash
docker stop kafka2
```

3. Mở lại `describe` topic sau vài giây:

```bash
docker exec -it kafka1 bash
kafka-topics --describe --bootstrap-server kafka1:9092 --topic user-topic
```

Bạn sẽ thấy:

- `Leader` được chuyển sang broker khác (failover).
- `Isr` còn lại 2 broker đang hoạt động.

4. Quan sát log:

- **Producer**: vẫn tiếp tục gửi `-> Sent user: ...` bình thường.
- **Consumer**: vẫn tiếp tục nhận `<- Received user: ...` bình thường.

Điều này chứng minh: **khi broker leader bị dừng, cluster tự động bầu leader mới và hệ thống vẫn hoạt động bình thường** → đạt yêu cầu bài tập về high availability của Kafka cluster.

### 8. Ghi chú thêm (Windows)

- Nếu port 8081 bị chiếm, có thể dùng PowerShell để tìm và kill process:

```bash
netstat -ano | findstr :8081
taskkill /PID <PID> /F
```

- Luôn khởi động Docker Desktop trước khi chạy `docker-compose up -d`.


