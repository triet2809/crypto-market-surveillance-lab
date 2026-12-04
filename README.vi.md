# Crypto Market Surveillance Lab

> 🇬🇧 English version: [README.md](README.md) (bản chính; sơ đồ kiến trúc nằm ở đó)

Hệ thống giám sát thị trường spot Binance theo thời gian thực, phát hiện dấu hiệu
**pump-and-dump** trên các cặp coin vốn hóa nhỏ. Đi kèm là phần nghiên cứu offline để chọn
và kiểm chứng bộ phát hiện trước khi đưa vào hệ thống live. Chỉ dùng dữ liệu public: không
API key, không tài khoản sàn.

**Trạng thái:** 🚧 Giai đoạn 0 — khung hạ tầng. Lộ trình chi tiết: [docs/PLAN.md](docs/PLAN.md).

## Ý tưởng chính

- **Live và replay giống hệt nhau từ Kafka trở về sau.** Hai nguồn cùng ghi một định dạng
  message vào cùng các topic. Toàn bộ phần xử lý phía sau dùng chung code.
- **Kafka là nguồn sự thật duy nhất.** DB được ghi bởi một consumer, không producer nào ghi
  thẳng vào DB. Nhờ vậy dữ liệu replay cũng vào DB theo đúng con đường của dữ liệu live.
- **Không nhìn trước tương lai (no look-ahead).** Detector tính theo *event time* (thời gian
  của sự kiện), chỉ dùng nến đã đóng và các giao dịch trong quá khứ. Tốc độ replay không được
  làm thay đổi kết quả alert, và điều này được kiểm chứng bằng test.
- **Phân quyền tối thiểu (least privilege).** Service dùng role sở hữu schema, Grafana dùng
  role chỉ đọc, mọi cổng chỉ mở trên `127.0.0.1`.

## Chạy nhanh

Chỉ cần Docker Desktop. Java 21 và Python 3.12 chỉ cần khi phát triển.

```bash
docker compose up -d
```

| Thành phần | Địa chỉ | Đăng nhập (mặc định local) |
|---|---|---|
| Grafana | http://localhost:3000 | `admin` / `admin_dev` |
| Kafka UI | http://localhost:8085 | — |
| TimescaleDB | `localhost:15432`, db `surveillance` | xem `.env.example` |
| Kafka (từ máy host) | `localhost:9094` | — |

Muốn đổi mật khẩu hoặc cổng thì copy `.env.example` thành `.env` (đã được git-ignore)
**trước lần chạy đầu tiên**, vì role DB chỉ được tạo một lần khi volume còn trống.
Lệnh `docker compose down -v` xóa toàn bộ dữ liệu để chạy lại script khởi tạo.

## Kết quả · Hạn chế

_Sẽ cập nhật ở Giai đoạn 6. Kết quả âm cũng được báo cáo trung thực._
