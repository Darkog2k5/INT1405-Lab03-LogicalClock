# INT1405 — Bài tập Chương 03: Logical Clock Simulator (Lamport Timestamps & Vector Clocks)

## Thông tin chung (Nhóm A)
- **Trường:** Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh
- **Môn học phần:** INT1405 — Hệ thống Phân tán (Distributed Systems)
- **Họ và tên sinh viên:** Phạm Tuấn Kiệt
- **Mã sinh viên:** N23DCCN034
- **Email trường cung cấp:** n23dccn034@student.ptithcm.edu.vn
- **Lưu ý tài khoản Git:** Repo được tạo bằng email cá nhân; mọi liên lạc học vụ sử dụng email trường nêu trên theo đúng quy định.

---

## Mô tả bài tập (Nhóm B)

- **Chương học:** Lecture 03 — Time, Clocks, and Ordering of Events in Distributed Systems.
- **Đề bài chính thức:** *Logical Clock Simulator* — Cài đặt trình mô phỏng **Lamport Timestamps** và **Vector Clocks** trên các tiến trình phân tán có trao đổi thông điệp bất đồng bộ (asynchronous message passing).
- **Các yêu cầu kỹ thuật cốt lõi theo rubric:**
  1. **Lamport clock increment rules (30%):**
     - Sự kiện nội bộ (*Internal*): $L_i \leftarrow L_i + 1$
     - Sự kiện gửi (*Send*): $L_i \leftarrow L_i + 1$, đính kèm nhãn thời gian $t = L_i$ vào thông điệp.
     - Sự kiện nhận (*Receive*): $L_j \leftarrow \max(L_j, t) + 1$.
  2. **Vector clock merge accuracy (40%):**
     - Sự kiện nội bộ (*Internal*): $V_i[i] \leftarrow V_i[i] + 1$.
     - Sự kiện gửi (*Send*): $V_i[i] \leftarrow V_i[i] + 1$, đính kèm bản sao vector $V_i$ vào thông điệp.
     - Sự kiện nhận (*Receive*): $V_j[k] \leftarrow \max(V_j[k], V_{msg}[k])$ với mọi $k$, sau đó tăng $V_j[j] \leftarrow V_j[j] + 1$.
  3. **Concurrent event detection (30%):**
     - So sánh toàn bộ các cặp sự kiện để phân loại quan hệ **Happens-Before ($a \rightarrow b$)** và **Concurrent / Conflict ($a \parallel b$)** dựa trên Vector Clock.
     - Kiểm chứng điều kiện đồng hồ Lamport ($a \rightarrow b \implies L(a) < L(b)$) và chỉ rõ các cặp sự kiện mà **Lamport có $L(a) < L(b)$ nhưng thực tế lại đồng thời ($a \parallel b$)** theo Vector Clock (*Lamport false ordering*).

---

## Cấu trúc thư mục & Kiến trúc hệ thống

```text
INT1405-Lab03-LogicalClock/
├── clocks.py                # Cài đặt LamportClock và VectorClock (các quy tắc cập nhật & so sánh)
├── simulator.py             # Mô phỏng N tiến trình phân tán, hàng đợi thông điệp bất đồng bộ & xuất trace log
├── analyzer.py              # Phân tích quan hệ Happens-Before (->), Concurrent (||) và Lamport false ordering
├── main.py                  # Điểm vào CLI chạy kịch bản 3 tiến trình (P1, P2, P3) và xuất logs/event_trace.txt
├── test_logical_clock.py    # Bộ unit test (unittest) kiểm chứng quy tắc đồng hồ & phát hiện xung đột
├── logs/
│   └── event_trace.txt      # File log đầy đủ bảng sự kiện và kết quả phân tích nhân quả
├── screenshots/
│   ├── 01_simulation_trace.png
│   └── 02_conflict_detection.png
└── README.md
```

### Sơ đồ trao đổi thông điệp trong kịch bản mặc định (`P1`, `P2`, `P3`)

```mermaid
sequenceDiagram
    participant P1 as P1 [0,0,0]
    participant P2 as P2 [0,0,0]
    participant P3 as P3 [0,0,0]

    Note over P1: P1_e1 INTERNAL | L=1, V=[1,0,0]
    P1->>P2: m1 (sync_req) | P1_e2 SEND L=2, V=[2,0,0]
    Note over P3: P3_e1 INTERNAL | L=1, V=[0,0,1]
    P3-->>P2: m2 (telemetry_batch, delayed) | P3_e2 SEND L=2, V=[0,0,2]
    Note over P2: P2_e1 RECV m1 | L=3, V=[2,1,0]
    P2->>P3: m3 (ack_and_config) | P2_e2 SEND L=4, V=[2,2,0]
    Note over P1: P1_e3 INTERNAL | L=3, V=[3,0,0]
    Note over P3: P3_e3 RECV m3 | L=5, V=[2,2,3]
    Note over P2: P2_e3 RECV m2 (delayed) | L=5, V=[2,3,2]
    P2->>P1: m4 (commit_notice) | P2_e4 SEND L=6, V=[2,4,2]
    Note over P3: P3_e4 INTERNAL | L=6, V=[2,2,4]
    Note over P1: P1_e4 RECV m4 | L=7, V=[4,4,2]
```

---

## Hướng dẫn cài đặt & Kịch bản demo thủ công từng bước

### Yêu cầu môi trường
- **Python 3.10+** (chỉ sử dụng thư viện chuẩn của Python, **không cần `pip install`**).

### Kịch bản demo thủ công từng bước (Windows PowerShell / Terminal)

**Bước 1:** Mở terminal và di chuyển vào thư mục bài tập:
```powershell
cd D:\Subject\CHT_PT\Attendance_Labs\INT1405-Lab03-LogicalClock
```

**Bước 2:** Chạy trình mô phỏng để xem **bảng Event Trace** (Lamport Timestamp & Vector Clock của 12 sự kiện trên 3 tiến trình `P1`, `P2`, `P3`):
```powershell
python main.py --mode trace
```
- **Kết quả kỳ vọng:** Hiển thị bảng 12 sự kiện theo thứ tự thực thi, ghi rõ `Event ID`, `Proc`, `Type` (`INTERNAL`/`SEND`/`RECEIVE`), `Lamport`, `Vector (P1,P2,P3)` và mô tả thông điệp.

**Bước 3:** Chạy chế độ **phân tích nhân quả & phát hiện xung đột**:
```powershell
python main.py --mode conflict
```
- **Kết quả kỳ vọng:**
  - Tổng số cặp sự kiện đánh giá: `66` (tổ hợp $C(12, 2)$).
  - `44` cặp có quan hệ **Happens-Before (`->`)**, điều kiện đồng hồ Lamport đạt `PASS (a -> b => L(a) < L(b))`.
  - `22` cặp **Concurrent / Conflict (`||`)**, trong đó chỉ rõ `17` cặp **Lamport False-Ordering** (ví dụ `P1_e1 || P3_e2` có $L(\text{P1\_e1})=1 < L(\text{P3\_e2})=2$ nhưng vector `[1, 0, 0]` và `[0, 0, 2]` không so sánh được với nhau).

**Bước 4:** Chạy toàn bộ kịch bản và kiểm tra file log xuất ra tại `logs/event_trace.txt`:
```powershell
python main.py
Get-Content .\logs\event_trace.txt
```

**Bước 5:** Chạy bộ kiểm thử tự động (`unittest`) để xác minh các quy tắc Lamport, Vector Clock, tính bắc cầu nhân quả và phát hiện xung đột:
```powershell
python -m unittest -v test_logical_clock.py
```
- **Kết quả kỳ vọng:** Toàn bộ `9/9` test case đều `OK`.

---

## Ảnh chụp màn hình minh chứng

### 1. Bảng Event Trace (Lamport Timestamp & Vector Clock)
![Event Trace](screenshots/01_simulation_trace.png)

### 2. Phân tích quan hệ nhân quả & phát hiện xung đột (`||`)
![Conflict Detection](screenshots/02_conflict_detection.png)
