#!/usr/bin/env bash
set -u

PROJ_DIR="/home/phuc/sbpipe-project"
DRV_DIR="$PROJ_DIR/driver"
TEST_BIN="$PROJ_DIR/tests/sbtest"
FAIL=0

reset_mod() {
    rmmod sbpipe 2>/dev/null || true
    insmod "$DRV_DIR/sbpipe.ko" capacity=4096
}

run_case() {
    local code="$1"
    local desc="$2"
    shift 2
    reset_mod
    if timeout 5 "$@" >/tmp/tc_out.log 2>&1; then
        echo "[PASS] $code - $desc"
    else
        local rc=$?
        echo "[FAIL] $code - $desc (rc=$rc)"
        cat /tmp/tc_out.log
        FAIL=1
    fi
}

run_case "TC01" "Tao thiet bi tu dong" "$TEST_BIN" TC01
run_case "TC02" "Hai thiet bi doc lap" "$TEST_BIN" TC02
run_case "TC03" "Stream lseek ESPIPE" "$TEST_BIN" TC03
run_case "TC04" "Read FIFO qua cuoi buffer" "$TEST_BIN" TC04
run_case "TC05" "Read rong con writer thi ngu" "$TEST_BIN" TC05
run_case "TC06" "EOF khi het writer" "$TEST_BIN" TC06
run_case "TC07" "Write luu nhieu nhat co the" "$TEST_BIN" TC07
run_case "TC08" "Write day thi ngu" "$TEST_BIN" TC08
run_case "TC09" "Ghi <= 64 byte nguyen khoi" "$TEST_BIN" TC09
run_case "TC10" "O_NONBLOCK EAGAIN" "$TEST_BIN" TC10
run_case "TC11" "Tin hieu khi read dang ngu" "$TEST_BIN" TC11
run_case "TC12" "Tin hieu khi write dang ngu" "$TEST_BIN" TC12
run_case "TC13" "Read con tro sai EFAULT" "$TEST_BIN" TC13
run_case "TC14" "Write con tro sai EFAULT" "$TEST_BIN" TC14
run_case "TC15" "poll() su kien doc ghi" "$TEST_BIN" TC15

reset_mod
exec 3</dev/sbpipe0
if rmmod sbpipe 2>/dev/null; then
    echo "[FAIL] TC16 - rmmod dang con file mo"
    FAIL=1
else
    exec 3<&-
    if rmmod sbpipe; then
        echo "[PASS] TC16 - rmmod bi tu choi khi mo, thanh cong sau khi dong"
    else
        echo "[FAIL] TC16 - rmmod that bai sau khi dong"
        FAIL=1
    fi
fi

reset_mod
if timeout 75 "$TEST_BIN" TC17 60 | tee /tmp/tc17.log; then
    echo "[PASS] TC17 - Stress 4W + 4R 60s"
else
    echo "[FAIL] TC17 - Stress 4W + 4R 60s"
    FAIL=1
fi

run_case "TC19" "Khong ngu khi giu lock" "$TEST_BIN" TC19

if dmesg | grep -Eqi 'BUG|WARNING|Oops|Call Trace'; then
    echo "[FAIL] TC20 - Phat hien loi trong dmesg"
    FAIL=1
else
    echo "[PASS] TC20 - dmesg sach"
fi

exit $FAIL
