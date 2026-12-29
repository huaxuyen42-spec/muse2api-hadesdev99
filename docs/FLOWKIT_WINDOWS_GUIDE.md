# Hướng dẫn Cài đặt Windows, Build Rust, Nâng cấp & Rollback (`v2.2.1-compat`)

Tài liệu này dành cho phiên bản **Muse2API HadesDev99 — FlowKit Compatible Edition (`v2.2.1-compat`)**, phát triển từ mã nguồn gốc [HadesDev99/muse2api](https://github.com/HadesDev99/muse2api) (`v2.2.1`, giấy phép [MIT](../LICENSE)). Xem chi tiết bản quyền và danh sách thay đổi tại [NOTICE](../NOTICE).

---

## 1. Yêu cầu hệ thống (Windows 10 / 11)

- **Python 3.11+** (có `pip` và `venv`)
- **Rust toolchain (`rustup`, `cargo`, `rustc`)** + **Visual Studio Build Tools (Desktop development with C++ / MSVC)** để biên dịch `muse-noise-worker.exe`
- **Git**

---

## 2. Cài đặt môi trường Python

Mở PowerShell tại thư mục gốc repository:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\pip.exe install -r requirements.txt
```

> Lưu ý: Từ `v2.2.1`, gói Python nằm trong thư mục `src/muse2api/`. Script `scripts/start_gateway.ps1` tự thiết lập `PYTHONPATH="<repo>\src;<repo>"`.

---

## 3. Biên dịch Rust Noise Worker (`muse-noise-worker.exe`)

Chạy lệnh sau tại thư mục gốc repository:

```powershell
Push-Location rust-worker
cargo build --release
Pop-Location
```

Kiểm tra binary sau khi build:

```powershell
Test-Path .\rust-worker\target\release\muse-noise-worker.exe
```

Chạy kiểm thử đơn vị Rust (khuyến nghị):

```powershell
Push-Location rust-worker
cargo test --release
Pop-Location
```

---

## 4. Cấu hình `.env` & Khởi chạy / Dừng dịch vụ

### 4.1 Tạo tệp `.env`

Sao chép mẫu Production chuẩn FlowKit:

```powershell
Copy-Item .env.flowkit.production.example .env
```

Mở `.env` và điền `MUSE2API_KEY` riêng của bạn (bắt đầu bằng `m2a_`). **Tuyệt đối không commit `.env`, `data\muse2api.db` hay `data\*.accounts.backup.json` lên Git.**

Các tham số trọng yếu trong hồ sơ `MUSE2API_FLOWKIT_PROFILE=1`:

| Biến môi trường | Giá trị khuyến nghị | Ý nghĩa |
| :--- | :--- | :--- |
| `MUSE2API_FLOWKIT_PROFILE` | `1` | Bật hồ sơ FlowKit: mặc định tắt Video Hedge, MCP, Cloudflare Tunnel, CLI setup, Auto-Update |
| `MUSE2API_HOST` / `MUSE2API_PORT` | `127.0.0.1` / `18611` | Chỉ lắng nghe loopback nội bộ |
| `MUSE2API_TRANSPORT` | `noise` | Chạy kênh Noise trực tiếp qua Rust Worker |
| `MUSE2API_RUST_WORKER` / `_PORT` | `1` / `18629` | Bật sidecar `muse-noise-worker.exe` trên cổng loopback |
| `MUSE2API_CONCURRENCY` | `16` | Số luồng đồng thời khởi điểm (có thể chỉnh nóng qua Admin UI) |
| `MUSE2API_VIDEO_HEDGE` | `0` | Tắt chạy dự phòng 2 tài khoản song song |
| `MUSE2API_MAX_TASKS` | `5000` | Sàn lưu lịch sử task phục vụ đối soát `Idempotency-Key` |

### 4.2 Khởi chạy & Dừng bằng PowerShell

```powershell
# Khởi chạy nền và tự kiểm tra /healthz
.\scripts\start_gateway.ps1

# Kiểm tra trạng thái sẵn sàng & Rust Worker
Invoke-RestMethod http://127.0.0.1:18611/healthz
Invoke-RestMethod http://127.0.0.1:18629/health

# Dừng sạch Gateway và Rust Worker của thư mục này
.\scripts\stop_gateway.ps1
```

---

## 5. Chạy kiểm thử tương thích FlowKit (Offline)

Kiểm thử chạy hoàn toàn cục bộ, không gọi ra `muse.ai` và không đụng dữ liệu thật:

```powershell
$env:PYTHONPATH = "$(Get-Location)\src;$(Get-Location)"
.\.venv\Scripts\python.exe -m pytest -q `
  tests/test_flowkit_compat.py `
  tests/test_video_smart_recovery.py `
  tests/test_noise_startup_wait_and_zh_regex.py `
  tests/test_v221_phase2b_acceptance.py `
  tests/test_phase2c_fault_injection.py `
  tests/test_phase2d_final_safety_audit.py `
  tests/test_migrate_muse_accounts.py

.\.venv\Scripts\python.exe tests/test_flowkit_video_contract.py
.\.venv\Scripts\python.exe tests/test_video_rolling_cooldown.py
```

Các biến môi trường kiểm thử tùy chọn:
- `MUSE2API_RUST_WORKER_BIN`: trỏ tới binary `muse-noise-worker.exe` nếu đặt ngoài `rust-worker\target\release\`.
- `FLOWKIT_CLIENT_ROOT`: trỏ tới thư mục mã nguồn FlowKit nếu muốn chạy kiểm tra trực tiếp với `MuseGatewayClient` (nếu bỏ trống, bộ test tự dùng client tương thích nội bộ).
- `MUSE2API_V203_COMPAT_ROOT`: trỏ tới thư mục `v2.0.3-compat` nếu muốn chạy bài diễn tập nâng cấp/rollback 2 chiều `v2.0.3 <-> v2.2.1`.

---

## 6. Quy trình Nâng cấp an toàn (từ `v2.0.3-compat` lên `v2.2.1-compat`)

1. **Xác nhận không có tác vụ đang chạy (`active_tasks = 0`)**, sau đó dừng dịch vụ cũ (`stop_gateway.ps1`).
2. **Sao lưu nguyên tử toàn bộ thư mục dữ liệu & cấu hình** sang một thư mục backup riêng kèm kiểm tra `SHA-256` và SQLite `PRAGMA integrity_check`:
   - `.env`
   - `data\muse2api.db` (và `-wal` / `-shm` nếu có)
   - `data\muse2api.accounts.backup.json`
   - `data\admin_auth.json`
   - `data\runtime-settings.json` (nếu có)
3. **Cập nhật mã nguồn lên `v2.2.1-compat`**, cập nhật gói Python (`.venv\Scripts\pip install -r requirements.txt`) và biên dịch lại `rust-worker` (`cargo build --release`).
4. **Cập nhật `.env`**: giữ nguyên `MUSE2API_KEY` cũ, bổ sung `MUSE2API_FLOWKIT_PROFILE=1`, `MUSE2API_TRANSPORT=noise`, `MUSE2API_VIDEO_HEDGE=0`, `MUSE2API_MAX_TASKS=5000`.
5. **Cập nhật `PYTHONPATH`** trong script khởi chạy thành `"<repo>\src;<repo>"` (hoặc dùng `scripts/start_gateway.ps1`).
6. **Khởi chạy và đối soát sau nâng cấp**:
   - Kiểm tra `GET /healthz`, `GET http://127.0.0.1:18629/health` (`version: 2.2.1`), `GET /admin/accounts` (đủ số tài khoản, cooldown `168h`/`24h`/`1h` nguyên vẹn).
   - Kiểm tra không còn tiến trình `muse-noise-worker.exe` mồ côi.

---

## 7. Quy trình Rollback khẩn cấp

SQLite `data\muse2api.db` giữ tương thích ngược cho bảng `accounts` và `tasks` giữa `v2.0.3-compat` và `v2.2.1-compat`:

1. Dừng dịch vụ hiện tại bằng `.\scripts\stop_gateway.ps1` và xác nhận `0` tiến trình `python`/`muse-noise-worker.exe` còn giữ file DB.
2. Chuyển mã nguồn / thư mục chạy về bản `v2.0.3-compat` (nhánh/tag `v2.0.3-compat` hoặc thư mục backup nguyên tử trước nâng cấp).
3. Khôi phục `.env` và (nếu cần đưa dữ liệu về đúng mốc trước nâng cấp) khôi phục `data\muse2api.db`, `data\muse2api.accounts.backup.json`, `data\admin_auth.json` từ thư mục backup đã xác minh `SHA-256`.
4. Khởi chạy lại phiên bản cũ (lưu ý `v2.0.3-compat` dùng `uvicorn app:app` ở thư mục gốc thay vì `muse2api.app:app`) và xác nhận `/healthz` + danh sách tài khoản.
