# Phạm vi Đồ án chuyên ngành (Cloud Streaming)

> **Tên đề tài:** Nghiên cứu và phát triển giải pháp truyền dẫn, lưu trữ và phân tích dữ liệu cho vùng trồng nông nghiệp trên nền tảng điện toán đám mây.
>
> **Phạm vi ứng dụng:** Giám sát vùng trồng **cây mè**, dữ liệu IoT **mô phỏng** từ ít nhất hai trang trại/tenant, dùng cùng các schema đã được nhóm chốt.
>
> **Ưu tiên nghiên cứu:** **Cloud data streaming** từ tiếp nhận dữ liệu, phân phối luồng, xử lý streaming/batch, lưu trữ lakehouse, đến đo lường hiệu năng/chi phí. **Không lấy xây dựng website làm trọng tâm.**
>
> **Thay đổi so với bản trước:** Ưu tiên **AWS IoT Core + Amazon MSK Provisioned + Amazon S3**, thay cho Kafka tự vận hành trên EC2. Spark chạy trên **EC2 trong cùng VPC với MSK** (MSK không mở ra Internet nên Spark ở máy local không kết nối trực tiếp được) để tránh đưa thêm một dịch vụ managed Spark trước khi có bằng chứng cần thiết. Đây là kiến trúc đề xuất và phải qua cost/compatibility pilot.
>
> **Cách triển khai cloud:** dựng thử **thủ công trên AWS Console** trước để kiểm chứng cấu hình (ghi lại từng thiết lập), sau đó mới mã hóa bằng Terraform.
>
> **Đối chiếu đề cương:** sáu yêu cầu của đề tài được ánh xạ tới tài liệu và hạng mục trong [research/README.md](research/README.md). Trọng tâm kỹ thuật vẫn là truyền dẫn, lưu trữ, phân tích trên cloud; YC1 (loại dữ liệu) và YC6 (phân tích cây mè) được đáp ứng ở mức nghiên cứu + nguyên mẫu tối thiểu; YC4 (AI agent) **chỉ ở mức nghiên cứu**, không triển khai nguyên mẫu trong đồ án chuyên ngành ([ADR-0007](adr/0007-ai-agent-research-only.md)). Các phần này không được kéo lùi tiến độ phần cloud.

## 1. Bài toán và câu hỏi nghiên cứu

Các giải pháp giám sát cảm biến nông nghiệp và dashboard tự vận hành đã phổ biến. Giá trị của đề tài nằm ở việc thiết kế, vận hành và **định lượng trade-off của một nền tảng cloud streaming** nhận dữ liệu từ nhiều trang trại, chịu được dữ liệu trùng/đến muộn, xây dựng lớp phân tích trên S3 và cho phép xử lý lại khi phát sinh lỗi.

**Câu hỏi chính:** Với cùng workload đo đạc vùng trồng mè, sử dụng các dịch vụ cloud-managed cho ingestion và message streaming, cùng cloud object storage cho kết quả phân tích, ảnh hưởng thế nào tới tính đúng đắn, ingestion latency, throughput, recovery, khả năng tăng tải và chi phí so với môi trường Kafka tự quản ở local?

Không tuyên bố tự động rằng cloud nhanh hơn, rẻ hơn, có autoscaling Spark, hoặc toàn bộ pipeline có high availability chỉ vì MSK/S3 là managed services.

## 2. Kiến trúc và các ranh giới bất biến

```text
Synthetic Generator / Replayer
    ├── local: publish trực tiếp vào Kafka Docker (dev/CI/baseline)
    └── cloud: MQTT/TLS, device identity → AWS IoT Core
                                           │ IoT Rule Kafka action / VPC destination
                                           ▼
                                Amazon MSK Provisioned
                              [3 input topics theo schema]
                                           │
                                           ▼
                              Spark on EC2 (Docker)
                              S1: STREAM Kafka → Bronze
                              S2: STREAM Bronze → Silver
                              B1: BATCH Silver → Gold
                                           │
                                           ▼
                                 Amazon S3 + Delta Lake
                           Bronze / Silver / Quarantine / Gold
                                           │
                                           ▼
                            Query/Validation + CLI/Notebook
                         [optional lightweight web viewer]
```

**Bất biến kiến trúc:** S1 và S2 sử dụng **Spark Structured Streaming**; B1 sử dụng **Spark Batch**. Không biến B1 thành streaming query, không bỏ qua Bronze/Silver. Ba topic đầu vào giữ tên/schemas thực tế trong repository; thêm topic output chỉ khi cần cho thí nghiệm, không bắt buộc chỉ để phục vụ UI.

**Lựa chọn MSK:** Ưu tiên **MSK Provisioned (SASL/SCRAM + TLS)** vì AWS IoT Core Kafka rule action hiện không hỗ trợ chuyển trực tiếp vào **MSK Serverless** (chỉ hỗ trợ IAM authentication phía Serverless). Chỉ provision cluster sau khi pilot xác nhận region, networking, auth, quotas và ngân sách. Không giả định chuyển broker chỉ là thay bootstrap URL.

**Compute:** EC2 vận hành Spark, không nhất thiết đặt PostgreSQL/backend/dashboard vào nhóm P0. Local Spark + Kafka vẫn dùng để phát triển, kiểm thử và thiết lập baseline. EC2 không được mô tả là autoscaling hay managed Spark.

## 3. Phạm vi P0 – Bắt buộc

| ID | Hạng mục | Điều kiện chấp nhận |
|---|---|---|
| P0-01 | Dataset & generator | Hai tenant trở lên; dữ liệu mè đồng schema; seed/fixture cho kết quả tái lập; ba nguồn soil/weather/activities nếu chúng đã là contract thống nhất |
| P0-02 | Baseline local | Kafka Docker + Spark S1/S2/B1 chạy được end-to-end, có input/expected outputs chuẩn và lệnh chạy rõ ràng |
| P0-03 | AWS IoT Core | Thiết bị/gateway mô phỏng kết nối MQTT/TLS; định danh X.509, IoT Policy giới hạn publish; logging và test từ chối publish sai quyền |
| P0-04 | IoT Core → Amazon MSK | **MSK Provisioned**; IoT Rule Kafka action qua VPC destination, TLS/SASL-SCRAM; đưa đúng các loại events vào topic tương ứng; test lỗi rule action và xác minh cách xử lý message thất bại |
| P0-05 | S1 Streaming → Bronze | Spark readStream Kafka, giữ nguyên payload và Kafka metadata, ghi Bronze; đối soát offsets/records theo phạm vi kiểm thử |
| P0-06 | S2 Streaming → Silver | Spark readStream Bronze, parse/schema validate, xác minh tenant/device, normalize, xử lý duplicate, event-time và quality flags/quarantine; không trộn tenant |
| P0-07 | B1 Batch → Gold | Spark batch đọc Silver, hourly block metrics cho soil và weather, join aggregate theo farm + window; rerun không tạo dòng trùng; kết quả khớp expected fixtures |
| P0-08 | Cloud Data Lakehouse | Spark đọc/ghi **Delta tables trên Amazon S3** cho Bronze, Silver, Gold, checkpoint phù hợp; định nghĩa writer ownership và test restart/reprocessing |
| P0-09 | Infrastructure & security | Pilot thủ công trên AWS Console có ghi lại cấu hình, sau đó Terraform cho MSK, IoT Core, S3, VPC/IAM, KMS/Secrets Manager và EC2 Spark tối thiểu; secret/certificate handling an toàn, không commit khóa; runbook tạo/hủy compute có kiểm soát và giữ dữ liệu cần thiết |
| P0-10 | Cloud streaming evaluation | Thí nghiệm có baseline và nhiều load levels: correctness, end-to-end latency, Kafka lag, throughput, Spark batch duration, S3 file/byte counts, error/retry/recovery; ghi nhận cấu hình phần cứng, version, region, số lần lặp |
| P0-11 | Cost evaluation | Dự toán trước khi triển khai, ghi nhận thời gian sử dụng và chi phí IoT Core, **MSK Provisioned (broker-hours + storage)**, EC2/EBS, S3, VPC networking, KMS key, secrets; báo cáo cost per workload và hạn chế |
| P0-12 | Evidence & reproducibility | Unit/integration tests, scripts, sample outputs, đồ thị kết quả, tài liệu hạn chế; chứng minh có thể chạy lại thí nghiệm mà không cần UI |
| P0-13 | Phân tích cây mè (YC6) | B1 bổ sung `days_after_sowing`, `crop_stage` theo giống và ngày gieo; bảng Gold `block_alerts` với hai cảnh báo `drought_at_flowering` và `waterlogging` theo ngưỡng mô phỏng có nguồn tham chiếu; Generator có kịch bản ground truth; chạy lại không tạo cảnh báo trùng — xem [data-contract](data-contract.md#phân-tích-cây-mè-trong-gold-p0-13) |
| P0-14 | Nghiên cứu tích hợp AI agent (YC4) | Tài liệu nghiên cứu: so sánh các phương án tích hợp, chọn tool-calling agent chỉ đọc, thiết kế lớp tool và quy tắc cách ly tenant, phương pháp đánh giá (bộ câu hỏi, chỉ số E9), rủi ro và giới hạn. **Không triển khai nguyên mẫu** trong đồ án chuyên ngành — xem [research/04-ai-agent.md](research/04-ai-agent.md), [ADR-0007](adr/0007-ai-agent-research-only.md) |
| P0-15 | Tài liệu nghiên cứu (YC1, YC2) | Phân loại dữ liệu vùng trồng và so sánh kiến trúc dữ liệu lớn, chốt kiến trúc lakehouse — [research/](research/README.md) |

**P0 là yêu cầu cốt lõi**, nhưng MSK là yếu tố chi phí/khả thi có thể cần cân nhắc theo giai đoạn. Nếu không đủ ngân sách, phải báo cáo ràng buộc và xin phê duyệt chính thức trước khi thay đổi scope; không được tự tuyên bố đã hoàn thành MSK bằng Kafka Docker.

## 4. Giảm tải lớp website

**Không bắt buộc** xây dựng website hoàn chỉnh, tự đăng ký, quản lý nông trại qua UI, realtime WebSocket, chatbot web, màn hình quản trị, hay alert workflow (gửi thông báo). Kết quả phân tích và khả năng cách ly tenant có thể chứng minh qua:

- **CLI hoặc notebook** đọc Gold bằng Spark/DuckDB hoặc query tool có kiểm soát;
- **Dashboard vận hành chỉ đọc** cho nhóm nghiên cứu ([services/web-api](../services/web-api/README.md), [ADR-0008](adr/0008-web-dashboard-streaming.md)): luồng trực tiếp từ Kafka, phân tích từ lakehouse, trang "Thông tin chung"; bộ chọn trang trại không phải cơ chế phân quyền tenant, không mở ra Internet;
- Báo cáo/tệp JSON minh họa kết quả từ các tenant riêng biệt;
- Tối đa **một trang web đơn giản chỉ đọc** (P1) nếu cần demo trực quan.

**Tenant isolation vẫn bắt buộc trong dữ liệu và trong các đường truy vấn công khai**; không bỏ yêu cầu này chỉ vì bỏ website. Không tạo user authentication chỉ để đáp ứng một dashboard không thuộc scope.

## 5. P1 – Chỉ làm sau khi P0 ổn định

- Viewer tối giản cho latest status và Gold hourly chart, không cần full-stack CRUD.
- Phân tích activity compliance theo `protocol.json`, daily Gold, các cảnh báo khác (`sensor_stuck`, `node_offline`, `low_battery`).
- Compaction/Delta maintenance nâng cao và khảo sát file layout.
- So sánh MSK broker configurations, scaling brokers/partitions, managed Spark (chỉ nếu ngân sách và thời gian đủ).
- Nguyên mẫu AI agent theo thiết kế trong [research/04-ai-agent.md](research/04-ai-agent.md): chuyển sang giai đoạn luận văn tốt nghiệp; agent không phải đối tượng đánh giá cloud streaming.

## 6. Phương pháp đánh giá

| ID | Thí nghiệm | Thước đo | Giới hạn diễn giải |
|---|---|---|---|
| E1 | Baseline correctness S1/S2/B1 | Bronze count, Silver duplicates/invalid, Gold expected values | Không sử dụng throughput thay correctness |
| E2 | Ingestion direct Kafka vs IoT Core → MSK | Publish-to-Kafka latency p50/p95, lỗi/trùng, throughput | Thay đổi nhiều thành phần; không quy toàn bộ khác biệt cho IoT Core |
| E3 | Throughput/load scaling | Records/s, Kafka lag, Spark processing time, backlog drain time | Chưa chứng minh horizontal scaling toàn hệ thống |
| E4 | Restart/recovery | Thời gian phục hồi, missing logical records, duplicate outputs, checkpoint behavior | Không phải thử nghiệm S3/MSK SLA hoặc HA toàn hệ thống |
| E5 | S3/Delta behavior | Write/read duration, file sizes/count, data expansion, batch recomputation | Tránh đồng nhất hóa S3 với filesystem POSIX |
| E6 | Cloud cost | Chi phí theo cấu phần, giờ cluster/broker chạy, chi phí trên 1M records | Không coi kết quả demo ngắn là production TCO |
| E7 | Security / tenant provenance | Unauthorized MQTT publish blocked, device-to-tenant mapping, cross-tenant tests qua query CLI | Không suy từ Kafka partition ra tenant isolation |
| E8 | Phân tích cây mè | Cảnh báo phát hiện so với ground truth của kịch bản (đúng/sai/bỏ sót), `crop_stage` đúng theo ngày gieo | Ngưỡng là giả định mô phỏng, không phải kết quả nông học thực địa |
| E9 | AI agent (chỉ thiết kế) | Phương pháp đánh giá được đặc tả trong research/04: tỉ lệ chọn đúng tool, tỉ lệ đúng số liệu, tỉ lệ rò rỉ chéo tenant (phải bằng 0). **Không chạy** trong đồ án chuyên ngành vì chưa có nguyên mẫu | Không phải đánh giá cloud streaming; kết quả sẽ phụ thuộc LLM được chọn |

Dùng `publish_at` theo đồng hồ thực cho latency, `event_time` cho xử lý nông học, tách rõ dữ liệu mô phỏng tăng tốc với thời gian thật. Ghi lại seed, input workload, version, instance type, broker config, number of partitions, Kafka retention, Spark triggers, location/network của generator, sample count và AWS region. Thực nghiệm baseline phải minh bạch sự khác nhau giữa phần cứng và đường mạng.

## 7. Các mốc thực hiện

1. **M0 — Contract freeze:** thực tế topic names/schema, device registry, event-time/tenant rules, fixtures và acceptance tests.
2. **M1 — Local reference pipeline:** S1/S2/B1 chạy đúng; local Parquet/JSON để debug; Kafka Docker làm baseline.
3. **M2 — S3 Delta integration:** S1/S2/B1 ghi/đọc Delta trên S3, checkpoints và recovery test.
   - **M2a — Phân tích cây mè (song song):** `crop_stage`, hai cảnh báo trong B1, kịch bản ground truth cho Generator.
4. **M3 — Cloud ingest & broker:** MQTT simulator → IoT Core → MSK Provisioned; security/config/secret và Kafka ingestion checks.
5. **M4 — Cloud compute integration:** Spark trên EC2 kết nối MSK và S3, toàn tuyến end-to-end.
   - **M4a — Nghiên cứu AI agent (song song, không nằm trên đường găng):** hoàn thiện tài liệu nghiên cứu, thiết kế tool và phương pháp đánh giá; không triển khai nguyên mẫu.
6. **M5 — Experiments & report:** E1–E8 (E9 chỉ ở mức thiết kế), cost accounting, đánh giá trade-offs, failure modes và giới hạn.
7. **M6 — Optional demo:** viewer tối giản, báo cáo lịch sử nếu còn thời gian.

## 8. Phân chia công việc

| Role | Trọng tâm | Bàn giao |
|---|---|---|
| Cloud/DevOps | IoT Core, MSK, S3, VPC/IAM/Secrets, EC2 Spark, Terraform, monitoring/cost | Infra configs + runbooks + benchmark evidence |
| Data/Spark (phân công giữa nhóm) | Generator (gồm kịch bản ground truth), event schemas, S1/S2/B1, data quality, Gold correctness, `crop_stage` và cảnh báo (P0-13) | Jobs + fixtures + tests + documented outputs |
| Nghiên cứu AI agent & Validation (phân công giữa nhóm, phù hợp vai trò AI) | Nghiên cứu tích hợp AI agent (P0-14, tài liệu); data access/provenance tests, tenant query boundary | research/04 hoàn chỉnh + kết quả E7 |

Ba thành viên vẫn có thể dùng các vai trò Cloud/DevOps, FullStack, AI, nhưng cần **giao lại việc cụ thể theo Cloud Streaming**, không buộc hai người dành phần lớn công sức cho website.

## 9. Definition of Done

- [ ] Đã thực sự chạy end-to-end: mô phỏng MQTT → **IoT Core → MSK Provisioned → Spark S1/S2/B1 → S3 Delta Gold**.
- [ ] Có kết quả đối soát đúng với fixture; không mất/trùng logical records trong các failure scenarios đã định nghĩa và hỗ trợ.
- [ ] Có kiểm thử thiết bị sai quyền, tenant provenance và phân loại lỗi ingestion.
- [ ] Có bằng chứng checkpoint/restart, B1 rerun correctness, dữ liệu vẫn được đọc sau compute restart.
- [ ] Có bài đo truyền dẫn, throughput, storage behavior và chi phí với baseline tương ứng.
- [ ] Có Terraform/runbook phù hợp, kiểm soát secrets, không public S3/Kafka tùy tiện.
- [ ] Không suy diễn cloud autoscaling, HA end-to-end hoặc production readiness khi chưa kiểm thử.
- [ ] Có `crop_stage` và hai cảnh báo nông học trong Gold, đối chiếu đúng với ground truth của kịch bản (E8).
- [ ] Có tài liệu nghiên cứu tích hợp AI agent (YC4): so sánh phương án, thiết kế tool, quy tắc cách ly tenant, phương pháp đánh giá E9; nguyên mẫu để giai đoạn sau.
- [ ] Có tài liệu nghiên cứu YC1, YC2, YC4 trong `docs/research/`.
- [ ] Website và chatbot web không phải điều kiện nghiệm thu.

## 10. Quyết định cần chốt qua pilot

1. **MSK Provisioned** broker type/count, retention, partitions, region; ước tính chi phí có thể chấp nhận.
2. Security: IoT Rule Kafka action tương thích SASL/SCRAM, Secrets Manager, VPC destination; điều kiện quay lại test khi provisioning thất bại.
3. Topology/device identity: đề xuất **một gateway thing cho mỗi farm** (thay vì mỗi node một certificate); mapping tenant/farm/block; hoạt động do backend sinh có cần đi qua IoT Core hay không.
4. Khoảng replay thử nghiệm, tối đa peak messages/s, giá trị lag mục tiêu, số lần lặp benchmark.
5. Delta/S3 transaction ownership: Spark driver/writers/checkpoints, rerun Gold, small file management.
6. Chi phí AWS tối đa và cơ chế dừng cluster, giữ lại dữ liệu S3, hạn chế rủi ro tài nguyên tồn tại sau demo.
7. Cơ chế quan sát kết quả: CLI/notebook hay viewer read-only; thống nhất không biến thành subproject website.
8. Ngưỡng cảnh báo `drought_at_flowering` và `waterlogging` (đề xuất trong [data-contract](data-contract.md#phân-tích-cây-mè-trong-gold-p0-13)), số giờ liên tiếp, mức nghiêm trọng; thời điểm bắt đầu kịch bản Generator phải nằm trong vụ theo `sowing_date`.
9. ~~Nhà cung cấp LLM cho agent~~ — không cần chốt trong đồ án chuyên ngành vì agent dừng ở mức nghiên cứu (ADR-0007); research/04 nêu các lựa chọn để quyết định ở giai đoạn sau.
10. Xác thực Spark → MSK (đề xuất IAM auth, SCRAM chỉ cho IoT Core) và KMS customer-managed key cho secret `AmazonMSK_*`.

## 11. Future improvements (không phải Đồ án Chuyên ngành)

Compute elasticity/managed Spark, scale-out Kafka consumers and partitions, MSK autoscaling alternatives, multi-AZ failure testing, thực IoT fleet, richer telemetry, data governance, predictive agronomic analytics, production authentication và full SaaS UI. Giữ chi tiết ở `docs/future-improvements.md`.

## Tài liệu tham khảo kỹ thuật cần xác minh khi triển khai

- AWS IoT Core Kafka Rule Action: https://docs.aws.amazon.com/iot/latest/developerguide/apache-kafka-rule-action.html
- AWS IoT Core Kafka VPC Destinations: https://docs.aws.amazon.com/iot/latest/developerguide/kafka-vpc-destination.html
- Amazon MSK pricing: https://aws.amazon.com/msk/pricing/
