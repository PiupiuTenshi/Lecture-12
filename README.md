# Chương 12 — Distributed File System (NFS/HDFS) Simulator

- **Trường** — Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh
- **Khoa** — Công nghệ Thông tin 2
- **Học phần** — INT1405 Hệ thống Phân tán
- **Sinh viên** — Phạm Minh Sáng (N23DCCN051)
- **Email trường** — n23dccn051@student.ptithcm.edu.vn

## Đề bài

Mô phỏng hệ thống tệp phân tán qua socket TCP, gồm VFS/Metadata Server và ba client. Cài đặt lookup và file handle kiểu NFS, cache close-to-open có TTL và đối chiếu thuộc tính, cùng lưu trữ theo chunk có hai bản sao kiểu HDFS. Minh chứng đọc được dữ liệu khi một DataNode hỏng và phục hồi đủ hai bản sao.

## Kiến trúc và giao thức

| Thành phần | Trách nhiệm |
| --- | --- |
| Client C1, C2, C3 | Gửi RPC TCP và quản lý cache riêng theo file handle |
| VFS/Metadata Server | Ánh xạ đường dẫn sang handle ngẫu nhiên, quản lý `mtime`, kích thước và danh sách chunk |
| DataNode D1, D2, D3 | Giữ các bản sao chunk trong bộ nhớ của server mô phỏng |

Mỗi kết nối TCP gửi một dòng JSON gồm `op` và `args`, rồi nhận một dòng JSON chứa `result` hoặc `error`. Các RPC tệp là `CREATE`, `LOOKUP`, `GETATTR`, `READ` và `WRITE`. `LAYOUT`, `CRASH` và `REPAIR` điều khiển phần mô phỏng. Nội dung byte được truyền dưới dạng Base64.

Client gửi dữ liệu thay đổi khi đóng tệp. Lần mở kế tiếp luôn kiểm tra `mtime` để phát hiện lần ghi của client khác, kể cả khi cache còn TTL. Trong một lần mở, lần đọc trong TTL dùng cache. Khi TTL 250 ms hết, client kiểm tra lại thuộc tính rồi chỉ tải dữ liệu nếu `mtime` đổi. Mỗi chunk 4 byte được đặt trên hai node khác nhau trong số các node đang chạy. Khi một node mất dữ liệu, server đọc từ bản còn lại và dùng `REPAIR` để phục hồi độ nhân bản.

## Cài đặt và chạy

Cài Python 3.9 trở lên. Chương trình dùng thư viện chuẩn. Tại thư mục bài lab, chạy lệnh sau để tự khởi động server trên cổng loopback khả dụng và chạy ba client qua socket thật.

```sh
python demo.py
```

Để quan sát hai tiến trình riêng, chạy `python server.py --port 8012` ở terminal thứ nhất và `python demo.py --port 8012` ở terminal thứ hai. Khởi động lại server trước khi chạy lại kịch bản với cùng đường dẫn mẫu.

## Dữ liệu mẫu và kết quả

- C1 tạo `/course/note.txt` và ghi `alpha-beta`. C2 đọc lại sau TTL, xác nhận `mtime` giữ nguyên và dùng cache.
- C3 ghi `gamma-delta` rồi đóng tệp. C2 mở lại, phát hiện `mtime` đổi, vô hiệu cache và đọc nội dung mới.
- Sau khi D1 hỏng, hai trong ba chunk còn một bản sao. C1 vẫn đọc được `gamma-delta`. Phục hồi sao chép các chunk còn thiếu để mỗi chunk có một bản ở D2 và một bản ở D3.

Xem [trace đầy đủ](trace.txt) để đối chiếu các lời gọi RPC, giá trị `mtime` và vị trí từng chunk.

## Ảnh minh chứng

Ảnh chọn các dòng từ output của lần chạy qua TCP.

![Output RPC cho TTL, đổi mtime, đọc khi DataNode hỏng và phục hồi chunk](images/filesystem-trace.png)
