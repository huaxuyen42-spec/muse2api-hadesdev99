# Muse2API HadesDev99 — FlowKit Multi-Provider Compatible Edition

Bản Gateway cục bộ hiệu năng cao **Zero-Chromium** dành cho **FlowKit Muse (`Flow x Muse` Multi-Provider)**, được phát triển và mở rộng từ upstream [`HadesDev99/muse2api`](https://github.com/HadesDev99/muse2api) theo giấy phép **MIT License**.

Thay vì mở nhiều tiến trình trình duyệt Chromium tốn hàng GB RAM khi chạy đa luồng, phiên bản này giao tiếp trực tiếp với VM của `muse.ai` qua kênh mã hóa **`Noise_XX_25519_AESGCM_SHA256` WebSocket** kết hợp **Rust Tokio Sidecar (`muse-noise-worker`)**, đồng thời tích hợp lớp tương thích **`flowkit_compat.py`** và công cụ chuyển đổi tài khoản 2 chiều an toàn **`tools/migrate_muse_accounts.py`**.

---

## 1. Tính năng nổi bật

- **Zero-Chromium (`Noise_XX` + Rust Tokio Worker):** Chạy đồng thời `10+` luồng tạo video với tổng RAM toàn Gateway (Python + Rust) chỉ khoảng `~85–95 MB`, `0` tiến trình Chromium nền khi render.
- **Tương thích hợp đồng FlowKit Multi-Provider (`flowkit_compat.py`):**
  - Hỗ trợ đầy đủ `POST /v1/videos` (`Idempotency-Key`, ghim cứng `account_id`, `one_send` chống tự xoay tài khoản ngầm sau khi gửi), `GET /v1/videos/{id}`, `GET /v1/videos/{id}/content`, `POST /admin/tasks/lookup`, `GET /admin/accounts`, `POST /admin/accounts/quota-refresh` và mở khóa hạn mức `POST /admin/accounts/{id}/video-limit/clear`.
  - **Bảo toàn nguyên văn prompt gốc** của người dùng (`0` tự ý sửa/chèn prompt).
  - Nhận diện chính xác hạn mức tạo video đa ngôn ngữ (`VI / EN / ZH`): hạn mức giờ (`HOURLY_VIDEO_LIMIT` — `1h`), ngày (`LIMIT_REACHED` — `24h`), tuần (`WEEKLY_VIDEO_LIMIT` — `168h` cố định, bao gồm các biến thể `"近 7 天的生成额度已用完"` / `"已用尽"`), giới hạn vùng (`REFUSAL_REGION`), `Scheduled Task` tiếng Trung (`安排...自动...重试` / `并安排了约`), lỗi trước khi gửi (`NOT_SENT`, không trừ quota) và đứt kết nối WebSocket sau gửi (`Noise 重连失败` / `Noise 轮询断连` -> `UNKNOWN_AFTER_SEND` để đối soát an toàn).
  - **Chờ khởi động VM cold-boot có giới hạn (`MUSE2API_NOISE_STARTUP_WAIT_MS` `<= 10s`/attempt):** Chia sẻ một ngân sách chờ bất đồng bộ tối đa `10s` giữa bắt tay WS `502/503/504` trước gửi, phản hồi `HTTP 502 startup_not_ready` khi daemon trong VM vừa thức dậy (giữ nguyên `session_id`, tuân thủ nghiêm `one_send` không bao giờ gửi lại khi EOF/reset/timeout/mất ACK), và kết nối lại chỉ đọc (`/chat/subscribe`, `/chat/history`) sau gửi.
  - Chấp nhận mọi video AI hợp lệ từ Muse (`Lavc62` / `Lavc63`, có tiếng hoặc không tiếng); chỉ từ chối `MUSE_OUTPUT_INVALID` khi có bằng chứng cấp lượt chạy (`tool` / `assistant`) cho thấy agent tự dựng video thay thế cục bộ trong sandbox.
- **Chạy song song hoàn toàn độc lập với Muse2API Classic (`:18610`):** Mặc định cấu hình trên cổng `127.0.0.1:18611` (Rust sidecar `127.0.0.1:18629`), tách riêng SQLite WAL (`data/muse2api.db`), pool tài khoản, trạng thái hạn mức và khóa `MUSE2API_KEY`.
- **Công cụ chuyển đổi tài khoản 2 chiều (`tools/migrate_muse_accounts.py`):** Chuyển tài khoản an toàn giữa `Classic (data/accounts.json)` và `HadesDev99 (data/muse2api.db)` kèm chế độ `--dry-run`, chống trùng theo định danh xác thực (`id` / fingerprint cookie xác thực), bảo toàn phiên/cooldown mới hơn và hỗ trợ `rollback` bảo toàn dữ liệu phát sinh sau chuyển đổi.

---

## 2. Yêu cầu hệ thống

- **Hệ điều hành:** Windows 10/11 (64-bit), Linux hoặc macOS.
- **Python:** `>= 3.11` (có `venv` và `pip`).
- **Rust Toolchain *(khuyến nghị)*:** `cargo` / `rustc` (`>= 1.78`, cài qua [rustup.rs](https://rustup.rs)) để biên dịch sidecar `rust-worker`. Nếu chưa biên dịch binary Rust, Gateway vẫn hoạt động qua `NoiseClient` thuần Python (`MUSE2API_RUST_WORKER=0`).
- **Vùng mạng / VPN:** Khi tạo video AI trên `muse.ai`, IP đầu ra (hoặc proxy gắn riêng cho tài khoản) cần ở quốc gia được `muse.ai` hỗ trợ tạo video (ví dụ Singapore, Mỹ...).

---

## 3. Cài đặt & Cấu hình (Windows PowerShell)

### 3.1. Clone repository & cài môi trường Python

Khuyến nghị đặt thư mục `muse2api-hadesdev99` ngang cấp với `flowkit-muse` và `muse2api-czg`:

```text
D:\Work\
  flowkit-muse\
  muse2api-czg\          (Provider Classic — cổng :18610)
  muse2api-hadesdev99\   (Provider HadesDev99 — cổng :18611)
```

```powershell
cd D:\Work
git clone https://github.com/huaxuyen42-spec/muse2api-hadesdev99.git muse2api-hadesdev99
cd muse2api-hadesdev99

python -m venv .venv
.\.venv\Scripts\pip.exe install --upgrade pip
.\.venv\Scripts\pip.exe install -r requirements.txt
```

### 3.2. Biên dịch Rust Tokio Noise Worker *(khuyến nghị)*

```powershell
cd rust-worker
cargo build --release
cd ..
```

Binary sau khi build nằm tại:
- Windows: `rust-worker\target\release\muse-noise-worker.exe`
- Linux / macOS: `rust-worker/target/release/muse-noise-worker`

### 3.3. Tạo file `.env` cục bộ

```powershell
Copy-Item .env.example .env
```

Mở `.env` và đặt khóa `MUSE2API_KEY` riêng cho máy của bạn (ví dụ sinh khóa ngẫu nhiên bằng Python):

```powershell
python -c "import secrets; print('m2a_' + secrets.token_hex(24))"
```

Cấu hình chuẩn trong `.env` khi dùng chung với FlowKit Multi-Provider:

```env
MUSE2API_KEY=m2a_<khoa-bi-mat-cua-rieng-ban>
MUSE2API_HOST=127.0.0.1
MUSE2API_PORT=18611
MUSE2API_TRANSPORT=noise
MUSE2API_RUST_WORKER=1
MUSE2API_RUST_WORKER_PORT=18629
MUSE2API_CONCURRENCY=16
MUSE2API_VIDEO_HEDGE=0
MUSE2API_MAX_TASKS=5000
MUSE2API_WG_PORT_START=18831
MUSE2API_WG_PORT_END=18850
```

> **Bảo mật:** Tuyệt đối không chia sẻ hoặc commit file `.env`, `MUSE2API_KEY`, cookie phiên đăng nhập hay thư mục `data/` lên Git.

---

## 4. Khởi động & Kết nối với FlowKit Muse

### 4.1. Khởi động Gateway

```powershell
$env:PYTHONUTF8 = "1"
.\.venv\Scripts\python.exe -m uvicorn app:app --host 127.0.0.1 --port 18611
```

*(Hoặc nếu đã đặt thư mục tại `..\muse2api-hadesdev99` cạnh `flowkit-muse`, bạn có thể bấm trực tiếp nút **Khởi động Muse** cho Provider **HadesDev99** ngay trên giao diện FlowKit Dashboard.)*

Kiểm tra nhanh trạng thái sẵn sàng:
- Health check: `http://127.0.0.1:18611/healthz`
- Readiness & Rust sidecar: `http://127.0.0.1:18611/readyz`
- Trang quản trị tài khoản: `http://127.0.0.1:18611/admin`

### 4.2. Kết nối vào FlowKit Muse (`Quản lý kết nối`)

1. Mở giao diện FlowKit Muse tại `http://127.0.0.1:5173/production/bulk/muse`.
2. Ở phần **Muse (video)** tại Tab 1, bấm **Quản lý kết nối**:
   - Kết nối tích hợp **HadesDev99** mặc định trỏ tới `http://127.0.0.1:18611` và tự đọc `MUSE2API_KEY` từ `..\muse2api-hadesdev99\.env` (hoặc bạn có thể dán khóa trực tiếp vào ô `API Key` — FlowKit mã hóa khóa trên đĩa bằng **Windows DPAPI** và không bao giờ trả khóa rõ ra API/log).
   - Bấm **Kiểm tra kết nối** để xác nhận trạng thái sức khỏe và số lượng tài khoản khả dụng.
   - Bạn cũng có thể bấm **Thêm kết nối** để khai báo nhiều cổng Gateway độc lập (`Classic` hoặc `HadesDev99`) trên các cổng loopback khác nhau.
3. Khi tạo lô mới, chọn **Provider Gateway** mong muốn (`Muse2api Classic` vẫn được giữ làm mặc định để tương thích 100% với các lô hiện có).

---

## 5. Chuyển đổi tài khoản giữa Classic và HadesDev99 (`tools/migrate_muse_accounts.py`)

Công cụ CLI độc lập `tools/migrate_muse_accounts.py` cho phép chuyển đổi một nhóm hoặc toàn bộ tài khoản hai chiều giữa **Classic (`data/accounts.json`)** và **HadesDev99 (`data/muse2api.db`)**.

> **Khuyến nghị:** Tạm dừng các lô đang chạy và dừng hai Gateway trước khi chạy lệnh ghi thật để tránh ghi đè trạng thái phiên đang hoạt động. Luôn chạy `--dry-run` trước để kiểm tra báo cáo mô phỏng.

### 5.1. Mô phỏng trước khi chuyển (`--dry-run`)

```powershell
.\.venv\Scripts\python.exe tools\migrate_muse_accounts.py migrate `
  --direction classic-to-hades `
  --classic "..\muse2api-czg" `
  --hades "." `
  --backup-root "..\backups\muse-migration" `
  --only-enabled `
  --count 10 `
  --dry-run
```

### 5.2. Chuyển thực tế (tự tạo gói backup SHA-256 & tắt tài khoản đã chuyển ở nguồn)

```powershell
# Chuyển 10 tài khoản đang bật từ Classic sang HadesDev99 (kèm đồng bộ trạng thái hạn mức sang FlowKit DB nếu cần)
.\.venv\Scripts\python.exe tools\migrate_muse_accounts.py migrate `
  --direction classic-to-hades `
  --classic "..\muse2api-czg" `
  --hades "." `
  --flowkit-db "..\flowkit-muse\flow_agent.db" `
  --backup-root "..\backups\muse-migration" `
  --only-enabled `
  --count 10
```

Chuyển theo danh sách ID / email chỉ định hoặc chuyển toàn bộ:
- Chỉ định từng tài khoản: `--select "acc_id_1" --select "user2@example.com"` hoặc `--select-file danh_sach.txt`
- Chuyển toàn bộ nguồn: `--all`
- Chiều ngược lại (`HadesDev99 -> Classic`): `--direction hades-to-classic`

### 5.3. Hoàn tác an toàn (`rollback`)

```powershell
# Kiểm tra gói backup trước khi hoàn tác
.\.venv\Scripts\python.exe tools\migrate_muse_accounts.py rollback `
  --backup-dir "..\backups\muse-migration\mig-<timestamp>" `
  --dry-run

# Thực hiện hoàn tác (tự động bảo toàn các task, tài khoản mới, phiên vừa gia hạn và cooldown mới phát sinh sau thời điểm migrate)
.\.venv\Scripts\python.exe tools\migrate_muse_accounts.py rollback `
  --backup-dir "..\backups\muse-migration\mig-<timestamp>"
```

**Các cam kết an toàn của công cụ migration:**
1. Chỉ gộp trùng (`dedup`) khi xác minh đúng danh tính (`id` hoặc fingerprint cookie xác thực `__Host-hatch_one_tap` / `hatch_native_auth_device` / `hatch_sess`); trùng nhãn/email nhưng khác danh tính sẽ được báo vào `conflicts` và giữ nguyên cả hai phía.
2. Chạy lặp lại không bao giờ ghi đè cookie có hạn mới hơn, quota mới hơn hoặc cửa sổ hạn mức `1h / 24h / 168h` dài hơn ở đích.
3. Lỗi ghi giữa chừng tự động rollback nguyên tử toàn bộ các kho dữ liệu; không bao giờ in giá trị cookie hay mật khẩu proxy ra màn hình/log.

---

## 6. Kiểm thử (`pytest`)

```powershell
.\.venv\Scripts\python.exe -m pytest `
  tests/test_noise_startup_wait_and_zh_regex.py `
  tests/test_flowkit_compat.py `
  tests/test_flowkit_video_contract.py `
  tests/test_video_smart_recovery.py `
  tests/test_migrate_muse_accounts.py -q
```

---

## 7. Giấy phép & Ghi nhận nguồn gốc (License & Attribution)

- **Giấy phép:** Phát hành theo giấy phép **[MIT License](LICENSE)** — giữ nguyên toàn văn bản quyền gốc `Copyright (c) 2026 MUSE2API Authors`.
- **Ghi nhận Upstream (Attribution):**
  - Dự án gốc: **[`HadesDev99/muse2api`](https://github.com/HadesDev99/muse2api)** của các tác giả `MUSE2API Authors` (kiến trúc gateway SQLite WAL, kênh truyền tải `Noise_XX_25519_AESGCM_SHA256`, sidecar Rust Tokio `muse-noise-worker`, One-Tap keepalive và giao diện quản trị).
  - Các phần mở rộng trong bản fork này: lớp tương thích hợp đồng FlowKit Multi-Provider (`flowkit_compat.py`), chuẩn hóa phân loại hạn mức video đa ngôn ngữ `1h / 24h / 168h` & kiểm chứng bằng chứng lượt chạy video, công cụ chuyển đổi tài khoản 2 chiều (`tools/migrate_muse_accounts.py`) cùng bộ kiểm thử hồi quy tương ứng (chi tiết tại [NOTICE](NOTICE)).
- **Trách nhiệm sử dụng:** Công cụ chỉ phục vụ mục đích nghiên cứu kỹ thuật và tự động hóa cá nhân trên máy cục bộ. Người dùng tự chịu trách nhiệm quản lý tài khoản và tuân thủ điều khoản dịch vụ của `muse.ai` cùng các bên thứ ba liên quan.
