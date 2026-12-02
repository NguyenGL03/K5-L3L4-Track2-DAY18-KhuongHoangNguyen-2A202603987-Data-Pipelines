# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Khương Hoàng Nguyên
- MSSV: 2A202603987
- Repo bài nộp: https://github.com/NguyenGL03/K5-L3L4-Track2-DAY18-KhuongHoangNguyen-2A202603987-Data-Pipelines
- Commit mã nguồn và log kiểm thử: `09091e08d1acc2e3bf42b00603f3a2dbe60492ba`.
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.11.9, Windows (build 26300), pytest 8.4.2.

## 2. Tóm tắt cách làm

Lab dùng dữ liệu vận đơn tổng hợp LogiX-VN để khảo sát cách thay đổi ở nguồn được ghi nhận và áp dụng vào bảng đối soát COD. M1 đọc WAL để thấy lịch sử thay đổi của vận đơn. M2 kiểm tra transaction ghi vận đơn và outbox, sau đó định tuyến sự kiện theo khóa vận đơn. M3 nạp một tập sự kiện CDC có sẵn vào broker mô phỏng để so sánh hai kiểu sink khi consumer crash và đọc lại. M4 đo WAL giữ lại theo tiến độ replication slot. M5 kiểm tra tương thích schema `BACKWARD` trước khi đăng ký phiên bản mới. [Mã triển khai](../../lab/src/template.py) · [Dữ liệu CDC dùng cho M3](../../lab/raw-data/logix_cod_events.jsonl)

Các phép thử chạy cục bộ với SQLite và mô hình WAL, Kafka, replication slot và schema registry của lab. Phạm vi kết luận là hành vi của mô hình trên dữ liệu được cấp. [Engine mô phỏng](../../lab/src/pipeline_engine.py) · [Phạm vi mô phỏng](../../docs/references/README.md)

## 3. Kết quả và bằng chứng

CP0 đã cài `pytest 8.4.2` trong `.venv` với Python 3.11.9. Ở lần chạy starter, FROZEN khớp 17/17 tệp, smoke chạy hết và autograder báo 10 test chức năng chưa đạt khi các TODO còn trống. Sau triển khai, smoke chạy thành công, autograder đạt 10/10, bộ test biên và FROZEN đạt 18/18. Lần chạy toàn bộ suite đạt 33/33, gồm 5 test bổ sung kiểm tra cấu trúc tài liệu. [Log core](../../lab/results/pytest-core.txt) · [Log edge và FROZEN](../../lab/results/pytest-edge.txt)

Lệnh tự kiểm từ thư mục gốc trên PowerShell.

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/src/template.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
```

### M1 — Delete Visibility

Replication slot được tạo ở LSN `0` trước khi nạp seed. Sau khi cập nhật `LX-HOP-001` và xóa cứng `LX-DEL-001`, batch trả về trạng thái hiện tại nên bỏ lỡ cả vận đơn đã xóa và trạng thái trung gian `DELIVERY_FAILED`. CDC ghi nhận `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` theo thứ tự. Với `LX-DEL-001`, CDC trả về một delete (`op='d'`) và một tombstone (`value=None`). Test M1 đạt 2/2. [Code M1](../../lab/src/template.py#L36) · [Kiểm thử M1](../../lab/tests/autograder/test_lab.py#L9) · [Log core](../../lab/results/pytest-core.txt)

### M2 — Transactional Outbox

Hai bản ghi vận đơn và outbox được ghi trong cùng một transaction SQLite. Lượt thành công có một hàng trong mỗi bảng. Khi chèn lỗi ngay sau lần ghi vận đơn, transaction rollback và cả hai bảng đều rỗng. Router gửi payload đã giải mã vào `logix.outbox.event.Shipment`, dùng `aggregateid` làm Kafka key và chuyển `event_id`, `event_type` vào headers. Trong ca kiểm tra định tuyến, ba sự kiện của cùng vận đơn đến cùng partition theo đúng thứ tự đã gửi. Test M2 đạt 3/3. [Code M2](../../lab/src/template.py#L101) · [Kiểm thử M2](../../lab/tests/autograder/test_lab.py#L27) · [Log core](../../lab/results/pytest-core.txt)

### M3 — Crash-and-Replay Proof

Bốn lượt dùng cùng tệp JSONL, với broker, consumer group và sink ở trạng thái mới cho mỗi lượt. Hai lượt có lỗi dừng sau thông điệp thứ tư, khi dữ liệu đã được ghi vào sink và offset chưa được commit. Consumer khởi động lại trong lượt đó với cùng group và cùng sink, đọc lại từ offset đã commit gần nhất. [Code M3](../../lab/src/template.py#L156) · [Kiểm thử M3](../../lab/tests/autograder/test_lab.py#L79) · [Log core](../../lab/results/pytest-core.txt) · [Log test biên](../../lab/results/pytest-edge.txt)

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Hai lượt merge khớp cả ba chỉ số. Append đã có thêm **7 dòng và 5.200.000 đồng** so với golden ngay ở lượt không crash vì mỗi lần ghi được giữ thành một dòng và delete không loại bỏ dòng cũ. So với chính lượt append không crash, replay làm tăng thêm **4 dòng và 3.050.000 đồng**. Test M3 đạt 2/2. Bộ test biên kiểm tra thêm crash ở thông điệp thứ 2 và thứ 8, cùng trường hợp batch chỉ có tombstone. [Test biên](../../lab/tests/test_edge_cases.py)

### M4 — Replication Slot Hygiene

Khi connector tạm dừng, 12 lượt ghi vào bảng ngoài publication làm lag của slot tăng đến **50.918 byte**, kích hoạt cảnh báo ở ngưỡng **32.768 byte**. Sau khi connector hoạt động lại, heartbeat đưa lag về **0 byte**. Khi kết thúc lượt mô phỏng, drop slot rồi reclaim đưa WAL còn giữ lại về **0 byte**. Test M4 đạt 1/1. [Code M4](../../lab/src/template.py#L286) · [Kiểm thử M4](../../lab/tests/autograder/test_lab.py#L95) · [Log core](../../lab/results/pytest-core.txt)

### M5 — Schema Evolution BACKWARD

| Schema thử | Kết quả | Lý do |
|---|---|---|
| v1 | Đăng ký version 1 | Schema đầu tiên của subject. |
| v2 | Đăng ký version 2 | Thêm `cod_fee_vnd` với default `0`. |
| v3 | Từ chối | Thêm trường bắt buộc `customs_clearance_code` thiếu default. |
| v4 | Từ chối | Đổi `cod_amount_vnd` từ `int` sang `string`. |

Registry giữ hai version đã được chấp nhận. Việc kiểm tra dùng quy tắc `BACKWARD` giản lược trong đề. Test M5 đạt 2/2. [Code M5](../../lab/src/template.py#L326) · [Schema đầu vào](../../lab/raw-data/schema_versions.json) · [Kiểm thử M5](../../lab/tests/autograder/test_lab.py#L102) · [Log core](../../lab/results/pytest-core.txt)

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua S1 để tập trung vào các bài thực hành core.

## 4. Quyết định kỹ thuật

Consumer ghi dữ liệu vào sink trước và chỉ commit offset khi xử lý xong batch. Nó theo dõi offset lớn nhất của từng partition, rồi commit offset kế tiếp để xác định vị trí đọc khi chạy lại. Tombstone được tính vào tiến độ consumer và được bỏ qua khi ghi sink. Thứ tự này giữ thông điệp trong phạm vi có thể replay khi consumer dừng giữa batch, với đánh đổi là sink có thể nhận lại những sự kiện đã áp dụng. Trong mô phỏng, merge dùng khóa `shipment_id` và LSN để áp dụng lại an toàn. Sink còn giữ LSN của lần xóa để sự kiện cũ không tạo lại hàng đã xóa. Append ghi thêm hàng mỗi lần nhận sự kiện nên phát sinh bản ghi lặp. [Consumer](../../lab/src/template.py#L156) · [Merge và append sink](../../lab/src/pipeline_engine.py#L460)

## 5. Khó khăn và cách xử lý

Khi tạo môi trường bằng Python 3.13 trên Windows, `python -m venv .venv` dừng ở bước `ensurepip` với `PermissionError` khi ghi wheel vào thư mục tạm. Tạo lại `.venv` bằng Python 3.11.9 và cài lại dependency của lab đã xử lý lỗi. Sau đó `pip check` xác nhận các phụ thuộc hợp lệ, smoke chạy hết và FROZEN khớp 17/17 tệp.

## 6. Tự đánh giá và sử dụng AI

Các lần chạy được ghi nhận cho thấy CP0 qua kiểm tra môi trường và CP1–CP5 đạt các kiểm tra tự động, gồm cả hai tiêu chí crash/replay của M3. Điểm chính thức còn phụ thuộc vào đánh giá code, bằng chứng và phần giải thích với TA. [Rubric](../../docs/RUBRIC.md)

**Sử dụng AI.** Codex hỗ trợ chuẩn bị CP0, triển khai bảy hàm của CP1–CP5, chạy bộ kiểm thử, lưu đầu ra pytest và soạn báo cáo. Hai tệp log chứa đầu ra gốc của pytest từ các lệnh Codex đã chạy. [Log core](../../lab/results/pytest-core.txt) · [Log edge và FROZEN](../../lab/results/pytest-edge.txt)

**Xác nhận cá nhân.** Khương Hoàng Nguyên đã rà soát và xác nhận nội dung bản báo cáo. Codex chạy lại toàn bộ bộ kiểm thử sau khi ghi nhận xác nhận này.

## 7. Tài liệu tham khảo

- Yêu cầu checkpoint, quy trình chạy thử và tiêu chí đánh giá. [Checkpoints](../../docs/CHECKPOINTS.md) · [Hướng dẫn thực hành](../../docs/student_guide.md) · [Rubric](../../docs/RUBRIC.md)
- Phạm vi mô phỏng và quy định bài nộp. [Tài liệu tham khảo của lab](../../docs/references/README.md) · [Quy định làm bài](../../docs/RULES.md) · [Hướng dẫn nộp](../../docs/SUBMISSION.md)
