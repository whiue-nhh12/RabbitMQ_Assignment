# Thực hành Publisher–Subscriber với RabbitMQ và Python

Dự án minh họa mô hình **Publisher–Subscriber** dùng **RabbitMQ** (fanout exchange `enrollment.events`) và **Python (`pika`, `sqlite3`)** cho bài toán đăng ký môn học của sinh viên.

## 1. Cấu trúc chương trình

| Vai trò | File | Chức năng | Queue mặc định |
| :--- | :--- | :--- | :--- |
| **Đăng ký (Publisher)** | [`publisher_registration.py`](publisher_registration.py) | Phát sự kiện đăng ký môn học (`event_id`, `student_id`, `course_id`, `credits`); hỗ trợ `--event-id` để phát lại thông báo cũ | *(Gửi vào exchange `enrollment.events`)* |
| **Email (Subscriber 1)** | [`consumer_email.py`](consumer_email.py) | In xác nhận `"Đã gửi email cho SV ..."` | `enrollment.email` |
| **Học phí (Subscriber 2)** | [`consumer_hoc_phi.py`](consumer_hoc_phi.py) | Cộng `số tín chỉ × đơn giá` (mặc định `100,000 VND`, cấu hình qua `TUITION_PER_CREDIT`), lưu SQLite và in tổng tiền | `enrollment.tuition` |
| **Thời khóa biểu (Subscriber 3)** | [`consumer_thoi_khoa_bieu.py`](consumer_thoi_khoa_bieu.py) | Lưu môn đã đăng ký vào SQLite và in danh sách môn của sinh viên | `enrollment.timetable` |
| **Thống kê sĩ số (Subscriber 4 - Câu 4)** | [`consumer_thong_ke.py`](consumer_thong_ke.py) | Đếm lượt đăng ký theo từng mã môn và in thống kê | `enrollment.statistics` |

Các module dùng chung:
- [`rabbitmq_common.py`](rabbitmq_common.py): kết nối broker, khai báo fanout exchange `enrollment.events` (`durable=True`), chọn queue riêng hoặc queue dùng chung `enrollment.shared` (khi `QUEUE_MODE=shared`), kiểm tra định dạng sự kiện.
- [`consumer_runtime.py`](consumer_runtime.py): vòng lặp nhận tin với `durable=True`, `basic_qos(prefetch_count=1)`, `auto_ack=False` và chỉ `basic_ack` sau khi xử lý xong.
- [`storage.py`](storage.py): lưu dữ liệu SQLite vào thư mục `data/` và chống xử lý trùng lặp theo `event_id` (`apply_once`) trong cùng một transaction.

---

## 2. Cách cài đặt và chạy từ đầu

### Yêu cầu
- Python 3.11 trở lên.
- Docker Desktop đang chạy.
- Windows PowerShell (hoặc Windows Terminal chia 4–5 ô).

### Bước 1: Chuẩn bị môi trường và khởi động RabbitMQ

Mở PowerShell tại thư mục gốc dự án và chạy:

```powershell
# (Tùy chọn) Xóa dữ liệu cũ nếu muốn chạy lại sạch từ đầu
Remove-Item -Recurse -Force data -ErrorAction SilentlyContinue
docker compose down -v

# Tạo môi trường ảo và cài thư viện pika
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

# Khởi động RabbitMQ
docker compose up -d
docker compose ps
```

- Cổng AMQP: `5672`
- Giao diện quản trị RabbitMQ Management: `http://localhost:15672` (tài khoản `rabbit_user`, mật khẩu `rabbit_pass` theo [`docker-compose.yml`](docker-compose.yml)).

### Bước 2: Chạy các chương trình

Mở 4 ô/cửa sổ PowerShell riêng, mỗi ô đều kích hoạt `.venv` (`.\.venv\Scripts\Activate.ps1`):

- **Ô 1 (Email)**:
  ```powershell
  python consumer_email.py
  ```
- **Ô 2 (Học phí)** *(ví dụ đặt đơn giá `120,000 VND`/tín chỉ)*:
  ```powershell
  $env:TUITION_PER_CREDIT = "120000"
  python consumer_hoc_phi.py
  ```
- **Ô 3 (Thời khóa biểu)**:
  ```powershell
  python consumer_thoi_khoa_bieu.py
  ```
- **Ô 4 (Đăng ký / Publisher)**:
  ```powershell
  python publisher_registration.py --student-id SV001 --course-id CS101 --credits 3
  ```

> **Lưu ý:** Cần chạy mỗi subscriber ít nhất 1 lần trước khi publish để RabbitMQ tạo queue durable và bind vào exchange `enrollment.events`.

### Bước 3: Kịch bản chạy thử 5 câu hỏi

1. **Câu 1 (Fanout broadcast)**: Chạy 3 subscriber ở Ô 1–3, publish 1 môn từ Ô 4 (`SV001`, `CS101`, `3` tín chỉ).
2. **Câu 2 (Queue dùng chung)**: Dừng 3 subscriber (`Ctrl+C`), đặt `$env:QUEUE_MODE = "shared"` ở cả 3 ô rồi chạy lại, sau đó publish liên tiếp 3 môn `CS201`, `CS202`, `CS203`. Xong thì dừng 3 subscriber và chạy `Remove-Item Env:QUEUE_MODE` ở cả 3 ô.
3. **Câu 3 (Tắt Học phí rồi bật lại)**: Khởi động lại cả 3 subscriber ở chế độ mặc định, nhấn `Ctrl+C` tắt **Ô 2 (Học phí)**, publish 5 môn (`CS301` → `CS305`) từ Ô 4, rồi bật lại `python consumer_hoc_phi.py`.
   ```powershell
   1..5 | ForEach-Object {
       $course = "CS30$_"
       python publisher_registration.py --student-id SV001 --course-id $course --credits 3
   }
   ```
4. **Câu 4 (Thêm subscriber mới)**: Mở thêm **Ô 5**, kích hoạt `.venv`, chạy `python consumer_thong_ke.py`, rồi publish từ Ô 4 cho `SV002` môn `CS101` (`3` tín chỉ) mà không sửa code publisher.
5. **Câu 5 (Gửi trùng 1 thông báo)**: Tạo 1 UUID cố định và publish 2 lần với cùng `--event-id`:
   ```powershell
   $eventId = [guid]::NewGuid().ToString()
   python publisher_registration.py --student-id SV003 --course-id CS401 --credits 4 --event-id $eventId
   python publisher_registration.py --student-id SV003 --course-id CS401 --credits 4 --event-id $eventId
   ```

### Dừng hệ thống

```powershell
docker compose down
```

*(Dùng `docker compose down -v` nếu muốn xóa luôn volume dữ liệu RabbitMQ).*

---

## 3. Báo cáo kết quả & trả lời 5 câu hỏi

### Câu 1: Đăng ký 1 môn: Email, Học phí, Thời khóa biểu có đều nhận được thông báo không?

- **Trả lời:** **Có.** Khi đăng ký 1 môn (`SV001`, `CS101`, `3` tín chỉ), cả **Email**, **Học phí** và **Thời khóa biểu** đều nhận được thông báo cùng lúc.
- **Giải thích:** Chương trình Đăng ký phát thông báo vào exchange kiểu `fanout` (`enrollment.events`). Mỗi subscriber tự khai báo một queue riêng (`enrollment.email`, `enrollment.tuition`, `enrollment.timetable`) và liên kết vào exchange này, nên RabbitMQ sao chép thông báo tới tất cả các queue.
- **Kết quả thực nghiệm (ảnh minh chứng):**
  - Publisher phát sự kiện `event_id=6223288e-0140-4cf1-8eb1-6eba17405c49` (`SV001`, `CS101`, `3` tín chỉ).
  - **Email** in: `Đã gửi email cho SV SV001: đăng ký môn CS101 (3 tín chỉ).`
  - **Học phí** (đơn giá `120,000 VND/tín chỉ`) in: `Học phí: SV001 đăng ký CS101, 3 tín chỉ (360,000 VND). Tổng: 3 tín chỉ, 360,000 VND.`
  - **Thời khóa biểu** in: `Thời khóa biểu SV001: CS101 (3 TC)`

![Kết quả Câu 1 - Cả 3 subscriber đều nhận được thông báo](images/cau1.png)

---

### Câu 2: Nếu cả 3 chương trình cùng đọc một hàng đợi thì chuyện gì xảy ra? Vì sao?

- **Trả lời:** **Mỗi thông báo chỉ được giao cho đúng 1 chương trình trong 3 chương trình xử lý**, hai chương trình còn lại sẽ không nhận được thông báo đó.
- **Giải thích:** Khi cả 3 subscriber bật `QUEUE_MODE="shared"` và cùng lắng nghe chung queue `enrollment.shared`, hệ thống chuyển từ mô hình Publish–Subscribe sang mô hình **Competing Consumers (Work Queue)**. RabbitMQ phân phối từng message trong hàng đợi theo lượt cho một consumer rảnh và xóa message khỏi hàng đợi sau khi được ack, chứ không phát bản sao cho tất cả consumer.
- **Kết quả thực nghiệm (ảnh minh chứng):**
  - Khi gửi liên tiếp 3 môn `CS201`, `CS202`, `CS203` cho `SV001`:
    - **Email** chỉ nhận `CS201`.
    - **Học phí** chỉ nhận `CS202` (tổng tăng thành `6` tín chỉ, `720,000 VND`).
    - **Thời khóa biểu** chỉ nhận `CS203` (danh sách thành `CS101 (3 TC), CS203 (3 TC)`).

![Kết quả Câu 2 - Chia thông báo khi đọc chung một hàng đợi](images/cau2.png)

---

### Câu 3: Tắt Học phí, đăng ký 5 môn rồi bật lại: Học phí có nhận đủ 5 không? Nếu mất thì sửa thế nào?

- **Trả lời:**
  - **Có, nhận đủ cả 5 môn** (với điều kiện queue của Học phí đã được tạo & liên kết trước khi tắt).
  - Nếu dùng cấu hình mặc định không bền vững (queue chưa tạo trước khi phát, `durable=False`/`auto_delete=True`, hoặc message không persistent / bật `auto_ack=True` làm mất tin khi consumer chết giữa chừng) thì thông báo **sẽ bị mất**.
- **Cách sửa (đã cài đặt trong chương trình):**
  1. Chạy consumer ít nhất một lần để khai báo trước queue với `durable=True` và bind vào exchange `enrollment.events`.
  2. Ở publisher ([`publisher_registration.py`](publisher_registration.py)), đánh dấu message lưu đĩa với `delivery_mode=pika.DeliveryMode.Persistent` và bật `confirm_delivery()`.
  3. Ở consumer ([`consumer_runtime.py`](consumer_runtime.py)), tắt tự động xác nhận (`auto_ack=False`) và chỉ gọi `basic_ack` sau khi đã cập nhật SQLite thành công.
- **Kết quả thực nghiệm (ảnh minh chứng):**
  - Sau khi dừng `consumer_hoc_phi.py` (`Đang dừng consumer...`) và phát 5 môn `CS301` → `CS305` (mỗi môn `3` tín chỉ), Email và Thời khóa biểu nhận ngay; còn các thông báo của Học phí được giữ an toàn trong queue `enrollment.tuition`.
  - Khi bật lại `python consumer_hoc_phi.py`, Học phí nhận và cộng đủ cả 5 môn `CS301` → `CS305`, tổng của `SV001` tăng lần lượt từ `9` tín chỉ (`1,080,000 VND`) lên `21` tín chỉ (`2,520,000 VND`).

![Kết quả Câu 3 - Tắt Học phí, phát 5 môn rồi bật lại vẫn nhận đủ](images/cau3.png)

---

### Câu 4: Muốn thêm chương trình Thống kê sĩ số từng môn, có phải sửa chương trình Đăng ký không?

- **Trả lời:** **Không phải sửa chương trình Đăng ký.**
- **Giải thích:** Trong kiến trúc Publish–Subscribe, publisher ([`publisher_registration.py`](publisher_registration.py)) chỉ biết đến exchange `enrollment.events` và hoàn toàn độc lập với danh sách subscriber. Khi bổ sung [`consumer_thong_ke.py`](consumer_thong_ke.py), chương trình mới tự khai báo queue riêng `enrollment.statistics` và bind vào exchange `enrollment.events` để nhận mọi sự kiện phát ra từ thời điểm đó trở đi (không tự nhận lại các sự kiện cũ trước lúc queue được tạo).
- **Kết quả thực nghiệm (ảnh minh chứng):**
  - Chạy nguyên lệnh ở chương trình Đăng ký cho `SV002`, môn `CS101`, `3` tín chỉ (`event_id=f68a7366-7d47-4302-96d5-61d79b677dbe`) mà không sửa code publisher:

![Kết quả Câu 4 - Publisher giữ nguyên khi thêm Thống kê](images/cau4registation.png)

  - Chương trình [`consumer_thong_ke.py`](consumer_thong_ke.py) nhận sự kiện từ queue `enrollment.statistics` và in ra: `Thống kê: môn CS101 có 1 lượt đăng ký.`

![Kết quả Câu 4 - Chương trình Thống kê nhận sự kiện mới](images/cau4thongke.png)

---

### Câu 5: Một thông báo bị gửi 2 lần: học phí có bị cộng 2 lần không? Sửa thế nào?

- **Trả lời:**
  - Nếu consumer không kiểm tra trùng lặp khi xử lý thì học phí **sẽ bị cộng 2 lần**.
  - Với cơ chế chống trùng đã cài đặt trong [`consumer_hoc_phi.py`](consumer_hoc_phi.py) và [`storage.py`](storage.py), học phí **không bị cộng 2 lần**.
- **Cách sửa (Idempotent Consumer):**
  1. Mỗi thông báo mang một mã định danh duy nhất `event_id` (UUID).
  2. Trong cùng **một transaction SQLite** (`apply_once` ở [`storage.py`](storage.py)), consumer chèn `event_id` vào bảng `processed_messages` (khóa chính `PRIMARY KEY`) bằng `INSERT OR IGNORE`:
     - Nếu `rowcount == 1` (chưa từng xử lý): cộng học phí và `commit`.
     - Nếu `rowcount == 0` (đã tồn tại `event_id`): bỏ qua việc cộng tiền, không cập nhật bảng `tuition_totals`, và vẫn gửi `basic_ack` để xóa message lặp khỏi queue.
- **Kết quả thực nghiệm (ảnh minh chứng):**
  - Gửi 2 lần liên tiếp cùng `event_id=3268a747-5231-4183-b3cd-c9f64142a681` (`SV003`, `CS401`, `4` tín chỉ).
  - **Học phí** lần 1 cộng `480,000 VND` (`Tổng: 4 tín chỉ, 480,000 VND`), lần 2 in: `Bỏ qua sự kiện trùng 3268a747-5231-4183-b3cd-c9f64142a681; tổng học phí không đổi.`
  - Tương tự, **Email** và **Thời khóa biểu** cũng nhận diện đúng `event_id` trùng và bỏ qua xử lý lặp.

![Kết quả Câu 5 - Chống cộng trùng học phí khi thông báo gửi 2 lần](images/cau5.png)
