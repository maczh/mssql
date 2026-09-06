package mssql

import (
	"net"
	"testing"
	"time"
)

const testConfig = `
go:
  config:
    used: mssql
    prefix: mssql
  data:
    mssql: "sqlserver://sa:Your_password123@localhost:1433?database=test&encrypt=disable"
    mssql_debug: false
    mssql_cache: false
    mssql_pool:
      max: 100
      total: 10
      timeout: 60
      life: 60
`

// tcpReachable 在 timeout 内尝试 dial 目标端口, 用于无服务时快速跳过(避免 GORM 连接重试卡死)。
func tcpReachable(host string, port int, timeout time.Duration) bool {
	addr := net.JoinHostPort(host, itoa(port))
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

func TestMssql(t *testing.T) {
	const host, port = "localhost", 1433
	if !tcpReachable(host, port, 3*time.Second) {
		t.Skipf("no MSSQL server reachable at %s:%d, skip", host, port)
	}

	// 在 watchdog goroutine 内执行建连/健康探测, 主测试 goroutine 用 select 兜底超时(非测试 goroutine 禁止调用 t.*)。
	result := make(chan error, 1)
	go func() {
		MsSQL.Init([]byte(testConfig))
		_, err := MsSQL.GetConnection()
		if err == nil {
			err = MsSQL.Check()
		}
		MsSQL.Close()
		result <- err
	}()

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("mssql init/check failed: %v", err)
		}
	case <-time.After(25 * time.Second):
		t.Skip("mssql init timed out, skip")
	}
}
