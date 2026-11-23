# Phạm vi Phase 1 – Đồ án chuyên ngành

> **Định hướng đề tài:** Xây dựng và đánh giá nền tảng giám sát vùng trồng mè dựa trên **cloud object storage và data lakehouse**. Website giám sát không được xem là đóng góp mới; website là lớp ứng dụng minh họa và kiểm chứng khả năng truy cập dữ liệu. Trọng tâm học thuật/kỹ thuật là **tổ chức pipeline dữ liệu, tích hợp cloud, tính đúng đắn, khả năng mở rộng lưu trữ, khôi phục và chi phí**.
>
> **Quyết định phạm vi (23/11/2026):** Trong Phase 1, **Amazon S3 là dịch vụ AWS duy nhất được sử dụng cho workload**. Các thành phần compute, streaming, database và web chạy trên máy phát triển qua Docker Compose. IAM/policies và công cụ quản lý quyền S3 là cấu hình AWS bắt buộc để truy cập S3, không phải các dịch vụ ứng dụng bổ sung. Không triển khai EC2, RDS, MSK, Glue, Athena, DynamoDB, Lambda, Cognito, Bedrock hoặc CloudFront như điều kiện hoàn thành Phase 1.
>
> Tài liệu này quy định *làm gì, vì sao làm, cách đo và khi nào coi là hoàn thành*; chi tiết triển khai nằm ở [architecture.md](architecture.md), dữ liệu ở [data-contract.md](data-contract.md), kiểm thử ở [testing.md](testing.md), mở rộng ở [future-improvements.md](future-improvements.md).

## 1. Bài toán và luận điểm nghiên cứu

### 1.1. Bài toán

Các website giám sát nông nghiệp và hệ thống IoT triển khai trên server tự quản đã tồn tại. Vì vậy, **chỉ xây dựng dashboard, cảnh báo và chatbot không đủ để khẳng định tính mới** của đồ án.

Dự án khảo sát cách một pipeline xử lý dữ liệu từ nhiều trang trại có thể sử dụng **Amazon S3 làm lớp lưu trữ phân tích dùng chung**, thay vì giữ toàn bộ dữ liệu lịch sử trên ổ đĩa hoặc database của một server ứng dụng. Số đo được mô phỏng có cùng schema cho các trang trại, chỉ tập trung vào cây mè.

### 1.2. Mục tiêu chính

1. **Cloud storage integration:** thiết lập và bảo vệ S3; Spark ghi/đọc các bảng Delta Lake trên S3, có thể tái lập bằng cấu hình được quản lý trong repository.
2. **Data pipeline correctness:** vận hành **S1 Streaming → Bronze**, **S2 Streaming → Silver**, **B1 Batch → Gold**; kiểm chứng bản ghi thô, làm sạch, loại trùng và tổng hợp theo giờ.
3. **Storage scalability evaluation:** đánh giá khi tăng số trang trại/số bản ghi và khối lượng dữ liệu: thời gian xử lý, tốc độ ingest, độ trễ ghi/đọc, số lượng file, dung lượng và chi phí S3. Không suy diễn khả năng mở rộng toàn hệ thống chỉ từ kết quả S3.
4. **Multi-tenant access control:** sử dụng cùng hạ tầng nhưng không cho người dùng/AI truy cập dữ liệu trang trại không được cấp quyền.
5. **Application validation:** một website tối thiểu và bộ công cụ truy vấn có kiểm soát chứng minh dữ liệu cloud có thể phục vụ chức năng giám sát thực tế.

### 1.3. Giới hạn của luận điểm Cloud

- S3 cung cấp **lớp lưu trữ đối tượng có khả năng mở rộng được quản lý**, không tự động giúp Kafka, Spark, PostgreSQL, Backend hoặc web tự scale.
- Vì compute Phase 1 vẫn ở local, đây là **hybrid proof of concept (local compute + cloud storage)**, **không phải** hệ thống cloud-native hoặc nền tảng có high availability end-to-end.
- Độ bền dữ liệu và tính sẵn sàng của S3 là đặc tính của dịch vụ; đồ án **không tuyên bố đã kiểm chứng độ bền/HA** bằng bài test tắt container.
- Việc so sánh với lưu trữ local nhằm nhận diện **trade-off** về khả năng tách storage khỏi compute, latency, maintenance và chi phí, không mặc định S3 nhanh hơn ổ đĩa local.

## 2. Kiến trúc và ranh giới Phase 1

```text
Synthetic Generator / Replayer (local)
    ├── soil-readings ───────┐
    ├── weather-readings ────┼──> Kafka (Docker)
    └── farm-activities ─────┘          |
                                       v
                             S1: Spark Streaming
                                       |
                               Bronze (raw events)
                                       |
                             S2: Spark Streaming
                                       |
                          Silver (clean + quarantine)
                                       |
                               B1: Spark Batch
                                       |
                             Gold (hourly metrics)
                                       |
                           Amazon S3 + Delta Lake
                                       |
                    Backend query layer / Dashboard / AI

PostgreSQL (Docker): users, tenant/farm/plot/device registry,
latest operational state and selected alerts.
```

**Ràng buộc bất biến:** **S1 và S2 phải là Spark Structured Streaming; B1 phải là Spark Batch.** Không tạo Gold bằng streaming trong Phase 1. B1 đọc dữ liệu Silver đã được materialize; khi có late events, chạy lại có kiểm soát để cập nhật kết quả Gold.

**Ghi chú luồng:** S1, S2, B1 ghi từng tầng vào các bảng tương ứng trên S3 khi tích hợp cloud. Trước khi có S3, dùng local Parquet và JSON debug exports để kiểm chứng thuật toán; đây là **mốc tạm thời**, không thay thế deliverable cuối là Delta Lake trên S3. Streaming phục vụ latest readings/alerts có thể là một nhánh mỏng từ dữ liệu đã kiểm tra, **không làm thay đổi ranh giới S1/S2/B1 và không tạo Gold bằng streaming**.

### 2.1. Sử dụng công nghệ

| Thành phần | Phase 1 | Giải thích |
| --- | --- | --- |
| AWS workload | **Amazon S3** | Lưu Bronze, Silver, Gold dưới định dạng Delta và checkpoints khi phù hợp |
| AWS access | IAM / bucket policy / credentials phù hợp | Cấp quyền tối thiểu, không commit secrets vào Git |
| Infrastructure as Code | Terraform | Quản lý bucket, encryption, public access block, IAM/policy cần thiết; không tự triển khai dịch vụ compute |
| Kafka | Docker/KRaft local | Event ingestion, không triển khai MSK |
| Spark | Docker local | Streaming S1/S2, Batch B1 |
| PostgreSQL | Docker local | Dữ liệu nghiệp vụ và serving tối thiểu |
| Backend, Frontend | Docker/local | Website chứng minh end-to-end, không triển khai production hosting |
| Chatbot | Tool-based query interface; LLM tùy chọn | Hỗ trợ câu hỏi giới hạn, chỉ đọc dữ liệu được cấp quyền; có thể đánh giá bằng test tools trước khi tích hợp LLM |
| Query layer | Spark batch / DuckDB nếu POC tương thích | Đọc Gold Delta trên S3 qua backend, không cần Athena/Glue |
| CI | GitHub Actions | Lint, schema, unit và integration local; bài test S3 bằng credentials tạm thời chỉ khi cấu hình an toàn |

## 3. Phạm vi chức năng và tiêu chí chấp nhận

### 3.1. P0 — Bắt buộc

| ID | Deliverable | Tiêu chí chấp nhận |
| --- | --- | --- |
| P0-01 | Synthetic dataset có thể tái lập | Có ít nhất 2 trang trại thuộc 2 tenants, 1 cây mè, schema thống nhất; generator cùng seed tạo cùng dataset; có fixtures/expected results cho kiểm thử |
| P0-02 | Kafka input | Hỗ trợ 3 topics: soil, weather, activities theo tên đang sử dụng trong repository; mỗi message có định danh và event-time đúng contract; Replayer hỗ trợ phát lại và tốc độ cấu hình được |
| P0-03 | S1 Streaming → Bronze | Đọc Kafka bằng `readStream`, giữ raw payload và Kafka metadata; ghi Bronze; không chủ ý bỏ dữ liệu sai/trùng; đối soát theo topic/partition/offset đối với phạm vi replay đã kiểm chứng |
| P0-04 | S2 Streaming → Silver | Đọc Bronze bằng `readStream`; parse, validate, chuẩn hóa UTC/đơn vị, xác minh device→tenant, loại trùng theo chính sách được ghi rõ; giữ quality flags và quarantine; không trộn dữ liệu tenant |
| P0-05 | B1 Batch → Gold | Đọc Silver bằng batch API; tính **hourly block metrics** gồm soil AVG/MIN/MAX, nhiệt độ, EC, weather aggregates, valid/invalid counts và completeness; join weather theo farm+window không nhân đôi lượng mưa; rerun không tạo duplicate Gold |
| P0-06 | Cloud Lakehouse trên S3 | Spark đọc/ghi được Delta Bronze/Silver/Gold bằng S3; mỗi bảng có đường dẫn và writer ownership rõ ràng; truy vấn lại được sau khi dừng/restart Docker; có bằng chứng commit/checkpoint/recovery |
| P0-07 | Terraform + S3 security | Provision bucket/policies qua Terraform; bật block public access, encryption; dùng scoped credentials; không có access keys trong code hoặc repository; chạy được quy trình cleanup có bảo vệ dữ liệu |
| P0-08 | Multi-tenant isolation | Có 2 tài khoản demo; Backend kiểm tra quyền farm/plot và lọc truy vấn; kiểm thử API/AI tool không trả dữ liệu tenant khác; quyền S3 chỉ cấp cho trusted services, không cấp trực tiếp cho browser |
| P0-09 | Website tối thiểu | Đăng nhập bằng tài khoản demo, xem danh sách ô của farm được quyền, số đo mới nhất, biểu đồ hourly từ Gold, thời điểm cập nhật và trạng thái thiếu dữ liệu; không bắt buộc thiết kế UI thương mại |
| P0-10 | Cảnh báo minh họa | Ít nhất **2 kịch bản có ground truth**: độ ẩm thấp và nguy cơ úng theo ngưỡng mô phỏng đã công bố; hiện đúng tenant; kiểm tra không nhân cảnh báo trùng khi retry |
| P0-11 | Cloud evaluation | Có thử nghiệm quy mô tăng dần và baseline local, báo cáo throughput, batch time, S3 read/write latency, file count/size, request/transfer cost ước tính và hạn chế; cùng logic, cùng dữ liệu đầu vào |
| P0-12 | Reproducibility & tests | Docker Compose/migrations/config mẫu; unit + integration tests cho S1/S2/B1; thử restart một streaming query; có README và log kết quả thực đo |

### 3.2. P1 — Nên làm nếu P0 hoàn thành ổn định

| ID | Hạng mục | Điều kiện |
| --- | --- | --- |
| P1-01 | Daily Gold + activity compliance | Hourly Gold đã đúng; có nhu cầu câu hỏi lịch sử theo ngày hoặc nhật ký quy trình |
| P1-02 | Chatbot LLM | Query tools bảo đảm tenant isolation và có bộ câu hỏi/đáp án chuẩn; tránh biến prompt engineering thành trọng tâm |
| P1-03 | UI realtime tự động cập nhật | Có đường latest-value đáng tin cậy; dùng SSE/WebSocket hoặc polling phù hợp; đo freshness riêng với Gold |
| P1-04 | Các cảnh báo khác | Offline, pin yếu, sensor stuck, hoạt động ghi muộn, sâu bệnh từ nhật ký — có dữ liệu và đồng hồ mô phỏng rõ ràng |
| P1-05 | Nâng cao Lakehouse maintenance | Compaction, `VACUUM`, retention, kiểm thử late data và reprocessing phức tạp; đo tác động đến S3 requests và small files |
| P1-06 | Observability chi tiết | Consumer lag, streaming progress, file growth, S3 request/cost dashboard |
| P1-07 | CRUD trang trại / user self-registration | Sau khi demo accounts và tenant isolation đã hoạt động |

### 3.3. Những gì không cần hoàn thành để nghiệm thu P0

- Tám loại cảnh báo, mô hình dự báo, tính ET0 chính xác, đánh giá sâu bệnh từ ảnh hoặc tự động điều khiển tưới.
- Full crop-season dashboard hoàn chỉnh, nhật ký canh tác với đầy đủ workflow, roles phức tạp hoặc SaaS billing.
- Di chuyển Kafka/Spark/Backend lên AWS, managed streaming, high availability, Kubernetes, production security certification.
- AI model fine-tuning; chatbot không phải thành phần chứng minh cloud storage scalability.

## 4. Câu hỏi đánh giá Cloud và thiết kế thí nghiệm

**Câu hỏi nghiên cứu chính:** Khi tách lớp lưu trữ phân tích của hệ thống giám sát mè khỏi compute server để sử dụng Amazon S3 + Delta Lake, hệ thống có những lợi ích và đánh đổi nào về dung lượng, tốc độ truy cập, tính phục hồi khi compute restart, vận hành và chi phí khi khối lượng dữ liệu tăng?

| Thí nghiệm | Phương pháp | Chỉ số cần báo cáo | Không được suy diễn |
| --- | --- | --- | --- |
| E1 — Đúng đắn dữ liệu | Cùng fixtures → S1/S2/B1; so với expected results | Counts, invalid/duplicate rates, Gold values, tenant isolation | Không dùng tốc độ để thay cho correctness |
| E2 — Local vs S3 storage | Chạy cùng input, Spark configs và compute; đổi local Parquet baseline so với S3 Delta, ghi rõ khác biệt format | Runtime, bytes read/written, p50/p95 nếu đo đủ samples, throughput, object/file counts | Đây là so sánh **hai cấu hình thực dụng**, không cô lập riêng hiệu ứng object storage; muốn kết luận riêng storage phải kiểm soát format |
| E3 — Scale theo dữ liệu | 1×, 10×, 100× fixture (hoặc mức khả thi sau pilot); compute giữ nguyên | S1/S2 progress, B1 duration, S3 total size, file growth, lag | Không chứng minh compute autoscaling vì compute cố định |
| E4 — Phục hồi | Restart Spark / container giữa replay; tiếp tục xử lý và rerun B1 | Missing/duplicate logical records, checkpoint behavior, recovery time | Không tương đương S3 HA/durability benchmark |
| E5 — Small files | Thay micro-batch interval hoặc compaction có kiểm soát | File count, average size, read time, request estimate | Không mặc định batch nhỏ luôn tối ưu latency |
| E6 — Chi phí | Ghi thời gian chạy, dung lượng, request classes và dữ liệu truyền | Chi phí S3 ước tính theo region/giá hiệu lực, cost per million records (ước tính) | Không coi là tổng TCO hoặc chi phí production, vì local compute chưa được định giá đầy đủ |

**Quy tắc đo:**

- Processing latency dùng **thời điểm publish theo đồng hồ thật → kết quả sẵn sàng**, không dùng `event_time` mô phỏng trong replay tăng tốc.
- Data freshness và event-time lateness được báo cáo riêng.
- Tính `valid_count`, `invalid_count`, completeness đúng với expected samples; khi không có weather records thì ghi **missing**, không diễn giải `rain_mm = 0`.
- Các chỉ số benchmark phải ghi lại: dataset seed, quy mô, số lần chạy, phiên bản Spark/Delta, CPU/RAM local, network, AWS region, thiết lập trigger và batch size.
- Với chi phí cloud, chỉ đặt **budget guardrail** ban đầu; ngưỡng chi phí tuyệt đối phải được chốt sau khi chạy pilot và đối chiếu AWS Pricing Calculator/billing.

## 5. Tiến trình triển khai và các cổng nghiệm thu

| Mốc | Công việc | Đầu ra chứng minh |
| --- | --- | --- |
| M0 — Contracts & fixtures | Đối chiếu schemas/topics, device registry, ground truth, test dataset | Schema tests + fixtures ổn định |
| M1 — Local correctness | Hoàn thiện S1/S2/B1 với local Parquet và JSON debug export | Bronze/Silver/Gold chính xác, chạy lại B1 không trùng |
| M2 — S3 Lakehouse | Terraform S3/IAM, tích hợp Delta, checkpoints, kiểm tra đọc lại sau restart | **Bắt buộc:** dữ liệu Delta thật trên S3 và test tương tác S3 thành công |
| M3 — Thin application | PostgreSQL local, backend authorization, web latest/history, 2 alerts | 2 tenants hoạt động độc lập, dashboard đọc đúng Gold |
| M4 — Evaluation | Local-vs-cloud experiments, tăng quy mô, fault tests, cost review | Báo cáo đồ thị/số liệu với hạn chế được giải thích |
| M5 — Optional features | Chatbot LLM, daily Gold, các cảnh báo và UI nâng cao | Chỉ triển khai sau khi M0–M4 đạt |

Có thể làm song song: FullStack dựng frontend/backend trên fixtures; AI chuẩn bị data quality tests, alert rules và query tools; Cloud/DevOps triển khai streaming và S3 foundation. Chỉ tích hợp khi contracts được thống nhất.

## 6. Phân chia trách nhiệm

| Vai trò | Deliverables chính | Phối hợp |
| --- | --- | --- |
| Cloud/DevOps | Kafka/Spark Docker, Terraform S3/IAM, tích hợp Delta Lake S3, checkpoints, CI, monitoring/benchmark, cloud cost report | Owner của cloud integration và thí nghiệm E2–E6; đồng phát triển S1/S2/B1 theo phân công |
| FullStack | PostgreSQL metadata/registry, authentication/authorization, backend query interfaces, dashboard tối thiểu | Bảo đảm user/tenant/farm access; fixtures cho frontend; kiểm thử API cross-tenant |
| AI | Generator/ground truth (nếu đã là owner trong nhóm), data quality & cảnh báo theo phân công; tenant-scoped query tools, bộ đánh giá câu hỏi | Hỗ trợ validation của Silver/Gold; chatbot LLM là P1, không được tự do truy cập S3/SQL |

**Ownership phải được ghi rõ trong issue board:** mỗi Spark job S1/S2/B1 có **một owner cụ thể**, người review và test contract; không suy diễn rằng một role phụ trách toàn bộ Spark nếu nhóm chưa phân công.

## 7. Demo tối thiểu cuối Phase 1

1. Hiển thị bucket/bảng Delta thực tế trên S3 (không cần mở AWS Console công khai), chứng minh ba tầng Bronze/Silver/Gold đọc được và có commit history.
2. Replayer phát sự kiện từ **hai tenants** vào Kafka; S1/S2 xử lý, B1 batch tổng hợp hourly Gold trên S3.
3. Hai tài khoản đăng nhập; mỗi người chỉ thấy farm/plot thuộc quyền mình; biểu đồ lịch sử được backend truy vấn từ Gold S3; latest state có thể lấy từ PostgreSQL local.
4. Kích hoạt hai kịch bản độ ẩm thấp/nguy cơ úng, cho thấy cảnh báo khớp ground truth và không lộ dữ liệu chéo.
5. Restart Spark; kiểm tra dữ liệu lịch sử vẫn còn trên S3, checkpoint/replay hoạt động trong phạm vi đã test, rerun B1 không nhân đôi Gold.
6. Trình bày kết quả đo **local baseline vs S3-based lakehouse** và khi tăng số lượng bản ghi: latency, throughput, file counts, chi phí ước tính, hạn chế của compute local.

Nếu có thời gian, bổ sung câu hỏi AI qua tool có kiểm tra tenant; không bắt buộc gọi một LLM thực để chứng minh giá trị Cloud ở Phase 1.

## 8. Definition of Done (DoD)

Phase 1 hoàn thành khi **tất cả** điều kiện sau đạt:

- [ ] S1 và S2 dùng **Spark Structured Streaming**; B1 dùng **Spark Batch**, không đổi ranh giới kiến trúc.
- [ ] S1/S2/B1 có test correctness, malformed/duplicate/late data và hai tenants.
- [ ] Amazon S3 được quản lý qua Terraform; Delta Bronze/Silver/Gold được **thực sự ghi/đọc trên S3** và hoạt động qua restart trong phạm vi test.
- [ ] Có demo account separation và dashboard tối thiểu truy vấn được lịch sử từ Gold S3.
- [ ] Có ít nhất hai cảnh báo được kiểm chứng bằng ground truth.
- [ ] Có báo cáo cloud experiments E1–E6 hoặc giải thích rõ thí nghiệm không thực hiện được và thay thế bằng số liệu nào; tối thiểu **E1, E2, E3, E4** phải được đo.
- [ ] Có kiểm soát AWS credentials, chi phí và không để lộ bucket/data công khai.
- [ ] Repository cung cấp runbook local → S3, CI tối thiểu và thông tin phiên bản phụ thuộc để tái lập.
- [ ] Báo cáo không tuyên bố đã chứng minh autoscaling/HA/production readiness khi chỉ có S3 cloud storage.

## 9. Ngoài phạm vi và hướng Phase 2

Phase 1 không dùng EC2, RDS, MSK, Glue, Athena, DynamoDB, Lambda, Cognito, Bedrock, CloudFront, Kubernetes, EKS, IoT Core hoặc cảm biến thật làm điều kiện nghiệm thu. Không cần production hosting, autoscaling compute, multi-AZ infrastructure, tenant-specific AWS accounts, kiểm thử HA hoặc fully managed cloud platform.

**Phase 2:** triển khai compute/services lên cloud khi có benchmark và ngân sách; nghiên cứu horizontal scaling, availability/recovery toàn hệ thống, secure IoT ingestion, tenant governance, data growth, weather sources thật và dự báo water stress. Chỉ thêm AWS managed services khi có nhu cầu kỹ thuật được đo đạc.

## 10. Các quyết định phải chốt trước khi code freeze

1. Tên topics và mapping chính thức giữa [data-contract.md](data-contract.md), JSON Schema và replayer.
2. Schema output Gold theo giờ, các trường bắt buộc để backend/AI đọc.
3. Device→tenant registry và việc xác thực source trong môi trường giả lập.
4. Đường phục vụ latest readings và nơi lưu alert state; chính sách idempotency khi ghi nhiều sinks.
5. Chính sách checkpoint và cách rerun Silver/Gold khi có late events.
6. Region S3, dự toán ngân sách, chiến lược cấp AWS credentials trong Docker/local/CI.
7. Test fixtures và ngưỡng hiệu năng phải được xác nhận bằng pilot, không hứa trước kết quả.
