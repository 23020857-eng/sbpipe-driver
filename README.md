# sbpipe - Linux Character Device Pipe Driver

Driver `sbpipe` mô phỏng cơ chế hàng đợi vòng (ring buffer) hỗ trợ nhiều tiến trình đọc/ghi đồng thời trên Linux kernel 7.0.

## Cấu trúc thư mục
- `driver/`: Mã nguồn kernel module (`sbpipe.c`, `Makefile`)
- `tests/`: Bộ kiểm thử tự động (`sbtest.c`)
- `logs/`: Kết quả chạy test và `dmesg`

## Cách biên dịch
make -C /lib/modules/$(uname -r)/build M=/home/phuc/sbpipe-project/driver modules
