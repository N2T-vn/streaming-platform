# Thí nghiệm trên AWS: chạy hai kiến trúc từ CloudShell

Tài liệu này hướng dẫn chạy toàn bộ pipeline trên AWS bằng **CloudShell + Terraform**, đo đạc và mang kết quả về để viết báo cáo. Hai kiến trúc là **hai lần chạy riêng**, mỗi kiến trúc một gói zip:

| Gói | Kiến trúc | Broker |
|---|---|---|
| `build/agristream-kafka-ec2.zip` | IoT Core → Apache Kafka trên EC2 → Spark EC2 → S3 | Kafka 3.9 (KRaft, 1 node) trên `t3.small`. IoT Core ghi qua listener `SASL_SSL` 9094; Spark và backend dùng `PLAINTEXT` 9092 trong VPC |
| `build/agristream-msk.zip` | IoT Core → Amazon MSK → Spark EC2 → S3 | MSK Provisioned, 2 × `kafka.t3.small`. IoT Core dùng SCRAM 9096; Spark và backend dùng IAM 9098 |

Hai gói dùng chung module Terraform (`network`, `gateway-iot`, `spark-ec2`), cùng code và cùng bộ đo `cloudbench`. Chỉ phần broker khác nhau, nên kết quả so sánh được với nhau.

**Không được chạy hai kiến trúc cùng lúc.** Cả hai dùng chung IoT thing `DT-TMU-01` và `DT-CLA-02`. Phải `destroy` kiến trúc này rồi mới `apply` kiến trúc kia.

Ngoài phạm vi chạy trên cloud: chatbot / AI agent (chỉ chạy local hoặc dừng ở thiết kế) và Kinesis Data Streams (chỉ so sánh trên giấy, xem [architecture.md mục 8](architecture.md#8-phương-án-broker)).

## 0. Trên máy bạn (mỗi lần code thay đổi)

```powershell
cd D:\Workspace\uni-works\261\dacn\streaming-platform
python tools/build_bundles.py
```

Kết quả: `build/agristream-kafka-ec2.zip` và `build/agristream-msk.zip`. Script giải nén thử từng gói và chạy `cloudbench --help`. Thấy dòng `unpacked and cloudbench --help ok` là đạt.

Lần đầu, xóa các tài nguyên đã dựng tay để tránh trùng tên: các IoT thing `DT-TMU-01`/`DT-CLA-02` (gỡ chứng chỉ cũ trước), các IoT rule cũ và VPC destination cũ, MSK cluster `agristream-msk`, EC2 Spark cũ. Giữ lại bucket `agristream-lakehouse-hcmut`.

**Thứ tự nên chạy:** `kafka-ec2` trước (rẻ hơn, tạo nhanh, lỗi chung nếu có sẽ lộ ra sớm), sau đó `msk`.

## 1. Cài đặt trong CloudShell (một lần cho mỗi gói)

Mở AWS Console → chọn region **Asia Pacific (Singapore) ap-southeast-1** → bấm biểu tượng `>_` (CloudShell) → **Actions → Upload file** → chọn `agristream-kafka-ec2.zip`.

```bash
mkdir -p ~/agristream-kafka-ec2 && cd ~/agristream-kafka-ec2 && unzip -oq ~/agristream-kafka-ec2.zip
bash infra/aws/terraform/scripts/install-terraform.sh
source activate.sh
bash infra/aws/terraform/scripts/make-csr.sh ~/agristream-certs DT-TMU-01 DT-CLA-02
tf init
```

- **Biết là được:** `terraform version` in ra `v1.9.8`, `make-csr.sh` liệt kê `*.private.key`, `*.csr`, `AmazonRootCA1.pem`, và `tf init` kết thúc bằng `Terraform has been successfully initialized!`.
- `activate.sh` khai báo `tf` (là `terraform -chdir=<root của gói>`) và `bench` (là `python3 -m cloudbench.bench`). Nó cũng đặt `TF_DATA_DIR=/tmp/tf-<kiến trúc>`, để plugin provider (khoảng 600 MB) không chiếm thư mục home 1 GB.
- Thư mục `~/agristream-certs` (chứa private key) dùng chung cho cả hai gói. Chỉ cần tạo một lần.

## 2. Mỗi lần mở lại CloudShell

```bash
source ~/agristream-kafka-ec2/activate.sh && tf init
```

- Lỗi `Required plugins are not installed`: `/tmp` đã bị xóa khi khởi động lại, chạy lại `tf init`. State vẫn an toàn trong `~`.
- Lỗi `ModuleNotFoundError: cloudbench`: chưa `source activate.sh` (lệnh này `cd` vào thư mục gói).

## 3. Dựng hạ tầng

```bash
time tf apply          # gõ yes
```

- **Kafka EC2:** khoảng 3–5 phút. **MSK:** 20–40 phút. CloudShell ngắt phiên sau 20–30 phút không có thao tác bàn phím/chuột, kể cả khi lệnh đang chạy. Với MSK, hãy chạy trong `tmux new -A -s apply` và thỉnh thoảng bấm vào tab. Nếu bị ngắt: `tmux new -A -s apply` để vào lại.
- **Biết là được:** `Apply complete! Resources: N added`, rồi một danh sách output (`iot_endpoint`, `spark_instance_id`, `dashboard_tunnel`, ...).
- **Ghi lại cho báo cáo:** thời gian `real` của `time tf apply` và số tài nguyên `N`.
- Sau khi apply xong, EC2 Spark còn cần khoảng **15 phút** cho lần boot đầu (cài Docker, build image Spark). Đợi rồi kiểm tra:

```bash
bench precheck
```

Tất cả các dòng phải là `[OK ]`. Dòng nào `[ERR]` sẽ có lệnh `fix:` đi kèm. Chưa xong boot thì đợi thêm rồi chạy lại.

**Chụp màn hình sau khi dựng (mỗi kiến trúc):**

| Trang Console | Chụp gì |
|---|---|
| VPC → Your VPCs / Subnets | VPC `agristream-*-vpc`, 2 public và 2 private subnet |
| IoT Core → Manage → Things | 2 thing; mở một thing → tab Certificates |
| IoT Core → Message routing → Rules | 3 rule `agristream_*`; mở một rule → Actions (Apache Kafka, VPC destination) |
| IoT Core → Message routing → Destinations | VPC destination ở trạng thái **Enabled** |
| MSK → Clusters → `agristream-msk` (gói msk) | tab Properties: broker type, số broker, phương thức xác thực (IAM, SASL/SCRAM) |
| EC2 → Instances | các EC2 với instance type, trạng thái Running |
| Secrets Manager | secret SCRAM (và truststore với kafka-ec2) |

Che account ID trong ARN trước khi đưa vào báo cáo.

## 4. Chạy thí nghiệm

```bash
tmux new -A -s run
bench scenarios        # xem danh sách
bench cost             # giá theo giờ của stack (Price List API) -> results/<kiến trúc>/cost.json
bench suite            # chạy lần lượt mọi kịch bản, bỏ qua kịch bản đã xong
```

Cả bộ chạy khoảng **1,5–2 giờ** cho mỗi kiến trúc: 9 kịch bản, mỗi kịch bản gồm thời gian gửi, thời gian chờ pipeline xử lý xong, và 3 phút chờ metric CloudWatch. Nếu bị ngắt phiên, vào lại bằng `tmux new -A -s run`. Muốn biết lệnh còn chạy không: `pgrep -af cloudbench`. Muốn xem kết quả đã có: `bench report`. Chạy lại `bench suite` sẽ tiếp tục từ kịch bản chưa xong. Muốn chạy riêng một kịch bản: `bench run steady-2 --scenario steady`.

| Kịch bản | Tải | Đo / kiểm tra cái gì |
|---|---|---|
| `smoke` | 5 msg/s × 60 s | Đường đi đầu-cuối chạy được |
| `steady` | 20 msg/s × 10 phút | Độ trễ từng chặng và tài nguyên ở tải nền |
| `load-60`, `load-120`, `load-180` | 60/120/180 msg/s | Thông lượng, độ trễ khi tải tăng. 180 msg/s là gần giới hạn 100 publish/s cho mỗi kết nối IoT, với 2 gateway |
| `quality` | 20 msg/s, 5 % bản trùng, 2 % ngoài khoảng, 1 % sai schema, 1 % sai nguồn | S2: loại trùng, gắn cờ, đưa vào Quarantine đúng lý do |
| `security` | 5 msg/s, 10 % payload giả farm khác, cộng 2 thử nghiệm | IoT Policy chặn publish sang topic của farm khác và chặn client ID lạ; S2 cách ly payload giả farm |
| `s1-pause` | 20 msg/s, dừng S1 120 s | Kafka giữ dữ liệu, S1 đọc bù khi chạy lại, không mất bản ghi, thời gian bắt kịp |
| `broker-restart` | 20 msg/s, khởi động lại broker ở giây 120 | MSK reboot broker 1 (còn broker 2) so với Kafka EC2 một node: tin nào không vào được Kafka thì nằm ở `iot-errors/` |

**Mỗi lần chạy, `cloudbench` tự làm các bước sau:**

1. **Precheck:** stack đang chạy đúng kiến trúc của gói, đúng prefix S3, các container đều chạy, VPC destination ở trạng thái Enabled. Sai thì dừng và in lệnh sửa.
2. **Gửi dữ liệu:** dùng chứng chỉ của từng farm như gateway thật (MQTT/TLS, QoS 1), theo đúng tốc độ đặt. Payload lấy từ generator của dự án. Mỗi giây ghi số tin đã gửi, số PUBACK nhận được và độ trễ PUBACK vào `per_second.csv`.
3. **Đọc lại đầu-cuối:** qua SSM, chạy `app.bench_verify` trên EC2 Spark, đối chiếu từng `event_id` đã gửi với Bronze, Silver, Quarantine và Gold. Tính độ trễ từng chặng, thời gian pipeline xử lý xong, số tin vào Kafka (theo end offset trước và sau), và các tin rule không ghi được (`iot-errors/`).
4. **CloudWatch:** sau 3 phút, lấy metric IoT (PublishIn, TopicMatch, Success/Failure của Kafka action), CPU của EC2 và CPU/bộ nhớ của MSK.
5. Lấy mẫu `docker stats` 30 giây một lần: CPU và RAM của từng job (S1, S2, B1, B2, web).

**Một lần chạy "đạt" khi:** không có tin nào đã nhận PUBACK mà mất không dấu vết; mỗi sự kiện ra đúng kết quả mong đợi ở S2; không có bản trùng trong Silver; không tin bị chặn nào lọt vào Kafka. Tin mà rule không ghi được và đã nằm trong `iot-errors/` (gặp ở `broker-restart` với Kafka EC2) được đếm riêng là "lỗi rule", không tính là mất không dấu vết.

**Chụp màn hình trong và sau khi chạy:**

1. Biểu đồ CloudWatch. Chạy `bench cwjson`, lệnh này in 2 đoạn JSON, mỗi lần chạy là một dải dọc (giờ UTC). Vào **CloudWatch → Metrics → All metrics → tab Graphed metrics → Source**, dán JSON rồi bấm **Update**. Chọn khoảng thời gian **Absolute**, múi giờ **Local**, khớp với cả bộ chạy. Chụp:
   - `throughput`: số tin/phút qua IoT, TopicMatch, Success/Failure của Kafka action;
   - `cpu`: CPU của EC2 Spark, EC2 Kafka hoặc các broker MSK.
2. Dashboard của dự án. Trên máy bạn, chạy lệnh trong `tf output dashboard_tunnel` (cần AWS CLI và Session Manager plugin), mở http://localhost:8000 trong lúc `steady` chạy. Chụp tab farm (số đo trực tiếp, "Luồng dữ liệu và độ trễ") và tab **Thông tin chung**.
3. Trong lúc `security` chạy: **IoT Core → Monitor**, hoặc CloudWatch metric `PublishIn.AuthError`.
4. Sau `broker-restart`: S3 → bucket → `iot-errors/` (với kafka-ec2), và MSK → cluster → tab Monitoring (với msk).
5. S3 → bucket → `exp-<kiến trúc>/`: các thư mục `bronze/`, `silver/`, `gold/`, `quarantine/`, `_bench/`.

## 5. Mang kết quả về

```bash
bench report                       # results/report.md + report.csv
zip -qr ~/results-kafka-ec2.zip results
```

Chọn **Actions → Download file** với đường dẫn `/home/cloudshell-user/results-kafka-ec2.zip`. Đặt file vào thư mục gốc repo trên máy bạn rồi báo mình. Mình sẽ giải nén, chạy lại `report`, kiểm tra từng lần chạy và viết `docs/cloud-results.md`.

## 6. Dọn dẹp — chỉ làm sau khi đã tải `results-*.zip` và chụp xong

```bash
tf destroy             # gõ yes
```

- **Biết là được:** `Destroy complete! Resources: N destroyed.` Sau đó kiểm tra các trang EC2 Instances, MSK Clusters, VPC, IoT Things/Rules, Secrets Manager đều không còn tài nguyên `agristream-*`.
- ENI của VPC destination có thể mất vài phút mới được gỡ. Nếu báo `DependencyViolation`, đợi 5–10 phút rồi chạy lại `tf destroy`.
- Dữ liệu `exp-*`, `artifacts/`, `iot-errors/` trong bucket lakehouse vẫn còn.
- Rồi chuyển sang gói kia: làm lại mục 1–6 với `agristream-msk`.
- Nên bật cảnh báo chi phí: thêm `budget_email = "..."` qua `tf apply -var budget_email=you@example.com`.

## 7. Số liệu cho báo cáo

| Nhóm | Số liệu | Lấy ở đâu |
|---|---|---|
| Chi phí | USD/giờ từng thành phần, USD/tháng nếu chạy 24/7 | `bench cost` → `results/<arch>/cost.json`, bảng cuối `report.md` |
| Chi phí theo lần chạy | USD/giờ × thời gian stack chạy (từ lúc apply đến destroy) | ghi lại giờ apply/destroy; đối chiếu Cost Explorer sau 24 giờ (lọc tag `Architecture`) |
| Triển khai | thời gian `tf apply`, số tài nguyên, thời gian EC2 boot xong | `time tf apply`; `precheck.json` (`spark_launch`, `spark_boot_done`) |
| Thông lượng | tốc độ đạt được so với tốc độ đặt, số tin vào Kafka, PublishIn.Throttle | `summary.json`, `report.md` |
| Độ trễ | gửi→IoT, IoT→Kafka, Kafka→Bronze, gửi→Bronze (p50/p95/p99), PUBACK p95, thời gian xử lý xong | `verify.json` (`latency_s`, `drain`), `per_second.csv` |
| Độ tin cậy | tỷ lệ tới lakehouse, mất không dấu vết, lỗi rule, bắt kịp sau khi dừng S1, ảnh hưởng của việc restart broker | `verify.json` (`evaluation`, `iot_errors`), `summary.json` (`faults`) |
| Chất lượng dữ liệu | bản trùng đã loại, số tin gắn cờ, Quarantine theo lý do | `verify.json` (`outcomes`, `duplicates_removed`) |
| Bảo mật | publish sang farm khác bị chặn, client ID lạ bị từ chối, payload giả bị cách ly | `summary.json` (`security`), `verify.json` |
| Tài nguyên | CPU max của EC2 Spark / Kafka / broker MSK, CPU và RAM từng container | `cloudwatch.json`, `docker_stats.csv`, `summary.json` (`containers_peak`) |
| Vận hành | việc phải tự làm với Kafka EC2 (TLS, SCRAM, truststore, restart) so với MSK | user data `scripts/kafka-ec2.sh`, kết quả `broker-restart` |

Cách đọc các cột nằm ở cuối `results/report.md`. Đồng hồ: `sent_at` lấy từ CloudShell, `iot_received_at_ms` từ IoT Core, Kafka timestamp do producer của IoT rule ghi, `ingested_at` do S1 ghi. Các đồng hồ này đồng bộ NTP nhưng có thể lệch nhau vài ms. Kafka→Bronze gồm cả chu kỳ trigger 10 s của S1.

## 8. Lỗi thường gặp

| Triệu chứng | Cách xử lý |
|---|---|
| `Error: ... AlreadyExists` khi apply | Tài nguyên dựng tay hoặc gói kia còn chạy. Xóa nó (mục 0), hoặc `tf destroy` ở gói kia |
| `precheck`: `IoT VPC destination IN_PROGRESS` | Đợi 2–5 phút |
| `precheck`: `Spark EC2 first boot NOT-DONE` | Đợi. Xem tiến trình bằng `aws ssm start-session --target <spark_instance_id>` rồi `sudo tail -f /var/log/cloud-init-output.log` |
| `precheck`: `truststore ... no value yet` (kafka-ec2) | EC2 Kafka chưa boot xong. Nếu sau 10 phút vẫn vậy, xem `/var/log/cloud-init-output.log` trên EC2 Kafka |
| `smoke` có `rule_errors` > 0 | Xem `iot_errors.error_samples` trong `verify.json`: lỗi SASL hoặc SSL thường do secret hoặc truststore; `TimeoutException` thường do security group |
| CloudShell bị ngắt | `source ~/agristream-<arch>/activate.sh && tf init`, rồi `tmux new -A -s run` |

Bộ đo đã được kiểm thử offline: client MQTT với một broker giả qua TLS hai chiều (có mô phỏng IoT Policy chặn), một lần chạy đầy đủ với moto (S3, CloudWatch, Secrets Manager), và `app.bench_verify` trên lakehouse Delta mẫu. Phần Terraform chưa được `validate` trên tài khoản thật: gặp lỗi khi apply thì gửi nguyên văn để sửa.
